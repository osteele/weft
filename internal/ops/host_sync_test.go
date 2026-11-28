package ops

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/inventoryqueue"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/ssh"
	srcsync "github.com/osteele/weft/internal/sync"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestIsJobInRunnerState_FinishedCountsAsPresent guards the regression that
// re-ran wj2348 on cool30: ensureQueuedJobsOnRemote forward-reconciles by
// re-dispatching synced-queued jobs that aren't visible in the runner's live
// state. Before the archive-on-add fix, a re-dispatched completed job was
// silently dropped by JobCompleted; after that fix it runs again. The fix
// here is to recognize state.Finished as "the runner knows about this job"
// so the forward-reconcile loop skips it (the right action is local-DB
// status reconciliation, not a fresh attempt).
func TestIsJobInRunnerState_FinishedCountsAsPresent(t *testing.T) {
	current := int64(7)
	state := &opsqueue.RunnerState{
		Current: &current,
		Pending: []int64{1, 2},
		Running: map[string]opsqueue.RunnerJobState{
			"3": {StartedAt: 100},
		},
		Finished: map[string]opsqueue.RunnerFinishedState{
			"42": {ExitCode: 0, FinishedAt: 200},
			"43": {ExitCode: 1, FinishedAt: 201},
		},
	}

	cases := []struct {
		jobID int64
		want  bool
		where string
	}{
		{7, true, "current"},
		{1, true, "pending head"},
		{2, true, "pending tail"},
		{3, true, "running"},
		{42, true, "finished (success)"},
		{43, true, "finished (failure)"},
		{99, false, "unknown id"},
	}
	for _, tc := range cases {
		if got := isJobInRunnerState(tc.jobID, state); got != tc.want {
			t.Errorf("isJobInRunnerState(%d) [%s] = %v, want %v", tc.jobID, tc.where, got, tc.want)
		}
	}

	// nil state must remain "not present" so the no-state-file path
	// continues to trigger re-dispatch (see the gate comment in
	// ensureQueuedJobsOnRemote).
	if isJobInRunnerState(1, nil) {
		t.Errorf("isJobInRunnerState(1, nil) = true, want false")
	}
}

// TestShouldRedispatchSyncedJob guards the regression where a failed payload
// probe re-dispatched jobs the runner had already finished. fetchRemoteJobPayloads
// used to fail the entire batch on one malformed line; the old guard gated the whole
// materialization check on payloadErr == nil, so a probe error re-ran every
// synced job — including ones state.json positively shows as Finished. The
// state-only branches (Finished/Running/Current) must NOT depend on the payload
// probe; only the Pending branch may, and an unavailable probe there means
// "unknown", so leave the entry in place.
func TestShouldRedispatchSyncedJob(t *testing.T) {
	runID := int64(7)
	finishedJob := &db.Job{ID: 42, LatestRunID: &runID}
	pendingJob := &db.Job{ID: 5, LatestRunID: &runID}
	absentJob := &db.Job{ID: 99, LatestRunID: &runID}

	state := &opsqueue.RunnerState{
		Pending: []int64{5},
		Finished: map[string]opsqueue.RunnerFinishedState{
			"42": {ExitCode: 0, FinishedAt: 200},
		},
	}
	probeErr := fmt.Errorf("parse remote job payload probe line")

	cases := []struct {
		name           string
		job            *db.Job
		state          *opsqueue.RunnerState
		payloads       map[int64]remoteJobPayload
		payloadErr     error
		wantRedispatch bool
	}{
		{
			name:           "finished job with payload probe error is NOT re-dispatched",
			job:            finishedJob,
			state:          state,
			payloads:       nil,
			payloadErr:     probeErr,
			wantRedispatch: false,
		},
		{
			name:           "pending job with payload probe error is left in place (unknown)",
			job:            pendingJob,
			state:          state,
			payloads:       nil,
			payloadErr:     probeErr,
			wantRedispatch: false,
		},
		{
			name:           "job absent from snapshot with payload probe error is left in place (unknown)",
			job:            absentJob,
			state:          state,
			payloads:       nil,
			payloadErr:     probeErr,
			wantRedispatch: false,
		},
		{
			name:           "job absent from state with confirmed missing payload is re-dispatched",
			job:            absentJob,
			state:          state,
			payloads:       map[int64]remoteJobPayload{99: {observed: true}},
			payloadErr:     nil,
			wantRedispatch: true,
		},
		{
			name:           "job absent from state with valid payload repairs lost admission",
			job:            absentJob,
			state:          state,
			payloads:       map[int64]remoteJobPayload{99: {observed: true, exists: true, runID: 7, runIDOK: true}},
			payloadErr:     nil,
			wantRedispatch: true,
		},
		{
			name:           "pending job with confirmed-missing payload is re-dispatched",
			job:            pendingJob,
			state:          state,
			payloads:       map[int64]remoteJobPayload{5: {observed: true}}, // exists=false: MISSING sentinel
			payloadErr:     nil,
			wantRedispatch: true,
		},
		{
			name:           "pending job with matching payload is materialized",
			job:            pendingJob,
			state:          state,
			payloads:       map[int64]remoteJobPayload{5: {observed: true, exists: true, runID: 7, runIDOK: true}},
			payloadErr:     nil,
			wantRedispatch: false,
		},
		{
			name:           "pending job with stale payload attempt is re-dispatched",
			job:            pendingJob,
			state:          state,
			payloads:       map[int64]remoteJobPayload{5: {observed: true, exists: true, runID: 6, runIDOK: true}},
			payloadErr:     nil,
			wantRedispatch: true,
		},
		{
			name:           "pending job with unreadable run id remains unknown",
			job:            pendingJob,
			state:          state,
			payloads:       map[int64]remoteJobPayload{5: {observed: true, exists: true, detail: "payload run_id is unreadable"}},
			payloadErr:     probeErr,
			wantRedispatch: false,
		},
		{
			name:           "nil state with failed probe remains unknown",
			job:            finishedJob,
			state:          nil,
			payloads:       nil,
			payloadErr:     probeErr,
			wantRedispatch: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldRedispatchSyncedJob(tc.job, tc.state, tc.payloads, tc.payloadErr, time.Time{}); got != tc.wantRedispatch {
				t.Errorf("shouldRedispatchSyncedJob = %v, want %v", got, tc.wantRedispatch)
			}
		})
	}
}

// TestShouldRedispatchSyncedJob_WaitsForRunnerToConsumePreviousDispatch pins
// the fence between "the runner does not have this job" and "the runner has
// not looked at our dispatch yet". The runner's cursor is the timestamp of
// the last queue command it applied, stamped by this machine when the command
// was created, so a cursor behind weft's last re-dispatch cannot confirm whether
// the runner has consumed it. Treating that unknown evidence as absence resets
// the durable dispatch and can append a duplicate.
func TestShouldRedispatchSyncedJob_DefersWithoutConfirmationOfPreviousDispatch(t *testing.T) {
	runID := int64(7)
	job := &db.Job{ID: 5, LatestRunID: &runID}
	payloads := map[int64]remoteJobPayload{5: {observed: true}} // confirmed missing
	redispatchedAt := time.Date(2026, 9, 24, 0, 11, 0, 0, time.UTC)

	cases := []struct {
		name           string
		cursor         string
		lastRedispatch time.Time
		wantRedispatch bool
		wantUnknown    bool
	}{
		{
			name:           "never re-dispatched acts on the first confirmed absence",
			cursor:         redispatchedAt.Add(-time.Hour).Format(time.RFC3339Nano),
			lastRedispatch: time.Time{},
			wantRedispatch: true,
		},
		{
			name:           "cursor behind the previous re-dispatch is unknown",
			cursor:         redispatchedAt.Add(-30 * time.Second).Format(time.RFC3339Nano),
			lastRedispatch: redispatchedAt,
			wantRedispatch: false,
			wantUnknown:    true,
		},
		{
			name:           "cursor past the previous re-dispatch confirms the loss",
			cursor:         redispatchedAt.Add(time.Second).Format(time.RFC3339Nano),
			lastRedispatch: redispatchedAt,
			wantRedispatch: true,
		},
		{
			name:           "unpublished cursor is unknown, not consumed",
			cursor:         "",
			lastRedispatch: redispatchedAt,
			wantRedispatch: false,
			wantUnknown:    true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			state := &opsqueue.RunnerState{Cursor: tc.cursor, Pending: []int64{5}}
			got := shouldRedispatchSyncedJob(job, state, payloads, nil, tc.lastRedispatch)
			if got != tc.wantRedispatch {
				t.Errorf("shouldRedispatchSyncedJob = %v, want %v (cursor %q, last re-dispatch %v)",
					got, tc.wantRedispatch, tc.cursor, tc.lastRedispatch)
			}
			reason := syncedJobPublicationUnknownReason(job, state, payloads, nil, tc.lastRedispatch)
			if !tc.wantUnknown && reason != "" {
				t.Errorf("unknown reason = %q, want none", reason)
			}
		})
	}
}

func TestParseRemoteJobPayloads_PreservesIndependentObservations(t *testing.T) {
	requested := map[int64]struct{}{5: {}, 42: {}, 99: {}}
	got, err := parseRemoteJobPayloads("5\t7\nmalformed\n42\tMISSING\n", requested)
	if err == nil || !strings.Contains(err.Error(), "malformed") {
		t.Fatalf("parse error = %v, want malformed-row diagnostic", err)
	}
	if p := got[5]; !p.observed || !p.exists || !p.runIDOK || p.runID != 7 {
		t.Fatalf("job 5 observation = %+v", p)
	}
	if p := got[42]; !p.observed || p.exists {
		t.Fatalf("job 42 observation = %+v, want confirmed missing", p)
	}
	if p := got[99]; p.observed || p.detail == "" {
		t.Fatalf("job 99 observation = %+v, want unknown with diagnostic", p)
	}
}

func TestRemoteJobPayloadsFromCompleteRunnerState(t *testing.T) {
	runID := int64(7)
	jobs := []*db.Job{
		{ID: 5, LatestRunID: &runID},
		{ID: 42, LatestRunID: &runID},
		{ID: 99, LatestRunID: &runID},
	}
	state := &opsqueue.RunnerState{
		PendingPayloadInventoryComplete: true,
		PendingPayloads: map[string]opsqueue.RunnerPayloadState{
			"5":  {Observation: opsqueue.ObservationPresent, RunID: 7},
			"42": {Observation: opsqueue.ObservationUnknown, Detail: "payload JSON is unreadable"},
		},
	}

	got, err := remoteJobPayloadsFromRunnerState(jobs, state)
	if err == nil || !strings.Contains(err.Error(), "job 42") {
		t.Fatalf("payload conversion error = %v, want job 42 diagnostic", err)
	}
	if payload := got[5]; !payload.observed || !payload.exists || !payload.runIDOK || payload.runID != 7 {
		t.Fatalf("job 5 payload = %+v, want matching present payload", payload)
	}
	if payload := got[42]; !payload.observed || !payload.exists || payload.runIDOK || payload.detail == "" {
		t.Fatalf("job 42 payload = %+v, want present payload with unknown identity", payload)
	}
	if payload := got[99]; !payload.observed || payload.exists {
		t.Fatalf("job 99 payload = %+v, want confirmed missing", payload)
	}
}

func TestRemoteJobPayloadsFromLegacyRunnerStateRemainUnknown(t *testing.T) {
	runID := int64(7)
	jobs := []*db.Job{{ID: 5, LatestRunID: &runID}, {ID: 99, LatestRunID: &runID}}
	state := &opsqueue.RunnerState{
		PendingPayloads: map[string]opsqueue.RunnerPayloadState{
			"5": {Observation: opsqueue.ObservationPresent, RunID: 7},
		},
	}

	got, err := remoteJobPayloadsFromRunnerState(jobs, state)
	if err == nil || !strings.Contains(err.Error(), "does not expose pending payloads") {
		t.Fatalf("payload conversion error = %v, want legacy-state diagnostic", err)
	}
	if payload := got[5]; !payload.observed || !payload.exists || !payload.runIDOK {
		t.Fatalf("job 5 payload = %+v, want independent present observation", payload)
	}
	if payload := got[99]; payload.observed || payload.detail == "" {
		t.Fatalf("job 99 payload = %+v, want unknown omission", payload)
	}
}

// TestShouldPruneStalePending exercises the classifier that decides whether
// a runner-pending entry should be cancelled via host_sync's reverse
// reconcile. The classifier is the contract surface — fixing it wrong
// either cancels legitimate work or leaks stale entries forever, both of
// which have hit production today.
func TestShouldPruneStalePending(t *testing.T) {
	cases := []struct {
		name      string
		job       *db.Job
		host      string
		wantPrune bool
		// reason prefix the classifier should emit for traceability.
		wantReasonPrefix string
	}{
		{
			name:             "nil job (deleted DB row) prunes",
			job:              nil,
			host:             "cool30",
			wantPrune:        true,
			wantReasonPrefix: "db_row_missing",
		},
		{
			name:             "completed job prunes",
			job:              &db.Job{Host: "cool30", Status: db.StatusCompleted},
			host:             "cool30",
			wantPrune:        true,
			wantReasonPrefix: "db_terminal:",
		},
		{
			name:             "failed job prunes",
			job:              &db.Job{Host: "cool30", Status: db.StatusFailed},
			host:             "cool30",
			wantPrune:        true,
			wantReasonPrefix: "db_terminal:",
		},
		{
			name:             "killed job prunes",
			job:              &db.Job{Host: "cool30", Status: db.StatusKilled},
			host:             "cool30",
			wantPrune:        true,
			wantReasonPrefix: "db_terminal:",
		},
		{
			name:             "canceled job prunes",
			job:              &db.Job{Host: "cool30", Status: db.StatusCanceled},
			host:             "cool30",
			wantPrune:        true,
			wantReasonPrefix: "db_terminal:",
		},
		{
			name:             "queued on different host prunes",
			job:              &db.Job{Host: "cool100", Status: db.StatusQueued},
			host:             "cool30",
			wantPrune:        true,
			wantReasonPrefix: "db_queued_on_other_host",
		},
		{
			name: "queued and retargeted to rental prunes (TargetKind=RentalInstance)",
			job: &db.Job{
				Host:     "cool30",
				Status:   db.StatusQueued,
				LaunchID: int64Ptr(99),
			},
			host:             "cool30",
			wantPrune:        true,
			wantReasonPrefix: "db_queued_on_other_host",
		},
		{
			name:             "queued and unplaced prunes (Host cleared)",
			job:              &db.Job{Host: "", Status: db.StatusQueued},
			host:             "cool30",
			wantPrune:        true,
			wantReasonPrefix: "db_queued_on_other_host",
		},
		{
			name:             "queued on same host does NOT prune (defensive)",
			job:              &db.Job{Host: "cool30", Status: db.StatusQueued},
			host:             "cool30",
			wantPrune:        false,
			wantReasonPrefix: "db_queued_here",
		},
		{
			name:             "running job does NOT prune (transient)",
			job:              &db.Job{Host: "cool30", Status: db.StatusRunning},
			host:             "cool30",
			wantPrune:        false,
			wantReasonPrefix: "db_transient:",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, reason := shouldPruneStalePending(tc.job, tc.host)
			if got != tc.wantPrune {
				t.Fatalf("prune = %v, want %v (reason=%q)", got, tc.wantPrune, reason)
			}
			if !strings.HasPrefix(reason, tc.wantReasonPrefix) {
				t.Fatalf("reason = %q, want prefix %q", reason, tc.wantReasonPrefix)
			}
		})
	}
}

// stubProbeRemoteNeedsState swaps probeRemoteNeedsStateFunc for the duration
// of a test, recording call count and the last needs slice it received.
func stubProbeRemoteNeedsState(t *testing.T, reply map[needStateKey]remoteNeedState) (calls *int, lastNeeds *[]pendingNeed) {
	t.Helper()
	prev := probeRemoteNeedsStateFunc
	t.Cleanup(func() { probeRemoteNeedsStateFunc = prev })
	calls = new(int)
	lastNeeds = new([]pendingNeed)
	probeRemoteNeedsStateFunc = func(_ string, needs []pendingNeed, _ time.Duration) (map[needStateKey]remoteNeedState, error) {
		*calls++
		*lastNeeds = needs
		return reply, nil
	}
	return calls, lastNeeds
}

// TestStageArtifactNeedsForHost_SkipsOnPremProducers verifies that when every
// producer is on-prem, the function returns without ever probing or calling
// getR2Client — those needs are satisfied by the producer's own queue runner.
func TestStageArtifactNeedsForHost_SkipsOnPremProducers(t *testing.T) {
	database := db.SetupTestDB(t)

	producerID, err := db.RecordQueued(database, "host-alpha", "/tmp", "produce", "producer")
	if err != nil {
		t.Fatalf("record producer: %v", err)
	}
	consumerID, err := db.RecordQueued(database, "host-alpha", "/tmp", "consume", "consumer")
	if err != nil {
		t.Fatalf("record consumer: %v", err)
	}
	if err := db.SetJobNeeds(database, consumerID, []string{fmt.Sprintf("output/x.bin:%d", producerID)}); err != nil {
		t.Fatalf("set needs: %v", err)
	}
	consumer, err := db.GetJobByID(database, consumerID)
	if err != nil {
		t.Fatalf("get consumer: %v", err)
	}

	probeCalls, _ := stubProbeRemoteNeedsState(t, nil)
	getR2 := func() (*r2.Client, error) {
		t.Fatal("getR2Client should not be called when all producers are on-prem")
		return nil, nil
	}
	failed := stageArtifactNeedsForHost(database, "host-alpha", db.BackendQueueRunner, []*db.Job{consumer}, time.Second, getR2, nil)
	if len(failed) != 0 {
		t.Fatalf("unexpected failures: %v", failed)
	}
	if *probeCalls != 0 {
		t.Fatalf("probeCalls = %d, want 0 (no rental needs to probe)", *probeCalls)
	}
}

// TestStageArtifactNeedsForHost_NoNeeds verifies the early-return for jobs
// with no --needs entries. No probe, no R2.
func TestStageArtifactNeedsForHost_NoNeeds(t *testing.T) {
	database := db.SetupTestDB(t)
	consumerID, err := db.RecordQueued(database, "host-alpha", "/tmp", "echo", "no-needs")
	if err != nil {
		t.Fatalf("record consumer: %v", err)
	}
	consumer, err := db.GetJobByID(database, consumerID)
	if err != nil {
		t.Fatalf("get consumer: %v", err)
	}
	probeCalls, _ := stubProbeRemoteNeedsState(t, nil)
	getR2 := func() (*r2.Client, error) {
		t.Fatal("getR2Client should not be called for jobs with no --needs")
		return nil, nil
	}
	failed := stageArtifactNeedsForHost(database, "host-alpha", db.BackendQueueRunner, []*db.Job{consumer}, time.Second, getR2, nil)
	if len(failed) != 0 {
		t.Fatalf("unexpected failures: %v", failed)
	}
	if *probeCalls != 0 {
		t.Fatalf("probeCalls = %d, want 0 (no needs)", *probeCalls)
	}
}

// TestStageArtifactNeedsForHost_BatchesProbeAcrossJobs verifies that a
// host-wide stage call issues exactly one probe regardless of how many queued
// jobs need probing — guards against the per-job-probe regression.
func TestStageArtifactNeedsForHost_BatchesProbeAcrossJobs(t *testing.T) {
	database := db.SetupTestDB(t)

	// Producer is a rental job (no host pin → producer.HasInventoryHost() is false).
	producerID, err := db.RecordQueued(database, "", "/tmp", "produce", "producer")
	if err != nil {
		t.Fatalf("record producer: %v", err)
	}

	jobs := make([]*db.Job, 0, 2)
	for i := 0; i < 2; i++ {
		consumerID, err := db.RecordQueued(database, "host-alpha", "/tmp", fmt.Sprintf("consume-%d", i), "consumer")
		if err != nil {
			t.Fatalf("record consumer: %v", err)
		}
		if err := db.SetJobNeeds(database, consumerID, []string{fmt.Sprintf("output/x-%d.bin:%d", i, producerID)}); err != nil {
			t.Fatalf("set needs: %v", err)
		}
		job, err := db.GetJobByID(database, consumerID)
		if err != nil {
			t.Fatalf("get consumer: %v", err)
		}
		jobs = append(jobs, job)
	}

	// Probe replies "marker present" for everything → no transfer, no R2.
	probeCalls, lastNeeds := stubProbeRemoteNeedsState(t, nil)
	probeRemoteNeedsStateFunc = func(_ string, needs []pendingNeed, _ time.Duration) (map[needStateKey]remoteNeedState, error) {
		*probeCalls++
		*lastNeeds = needs
		reply := make(map[needStateKey]remoteNeedState, len(needs))
		for _, n := range needs {
			reply[n.stateKey()] = remoteNeedState{markerExists: true, fileSize: 1, stagingSize: -1}
		}
		return reply, nil
	}

	getR2 := func() (*r2.Client, error) {
		t.Fatal("getR2Client should not be called when all markers are present")
		return nil, nil
	}
	failed := stageArtifactNeedsForHost(database, "host-alpha", db.BackendQueueRunner, jobs, time.Second, getR2, nil)
	if len(failed) != 0 {
		t.Fatalf("unexpected failures: %v", failed)
	}
	if *probeCalls != 1 {
		t.Fatalf("probeCalls = %d, want 1 (probe should batch across jobs)", *probeCalls)
	}
	if got := len(*lastNeeds); got != 2 {
		t.Fatalf("probe saw %d needs, want 2 (one per consumer)", got)
	}
}

func TestStageArtifactNeedsForHost_NamedAssetRestagesWhenMarkerExistsButFileMissing(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.UpsertNamedAsset(database, db.NamedAsset{
		Name:        "trace-v1",
		ContentHash: "0123456789abcdef",
		SizeBytes:   123,
		TargetPath:  "data/trace.jsonl",
	}); err != nil {
		t.Fatalf("upsert named asset: %v", err)
	}

	consumerID, err := db.RecordQueued(database, "host-alpha", "/tmp/project", "consume", "consumer")
	if err != nil {
		t.Fatalf("record consumer: %v", err)
	}
	if err := db.SetJobNeeds(database, consumerID, []string{"asset:trace-v1"}); err != nil {
		t.Fatalf("set needs: %v", err)
	}
	consumer, err := db.GetJobByID(database, consumerID)
	if err != nil {
		t.Fatalf("get consumer: %v", err)
	}

	probeCalls, lastNeeds := stubProbeRemoteNeedsState(t, nil)
	probeRemoteNeedsStateFunc = func(_ string, needs []pendingNeed, _ time.Duration) (map[needStateKey]remoteNeedState, error) {
		*probeCalls++
		*lastNeeds = needs
		reply := make(map[needStateKey]remoteNeedState, len(needs))
		for _, n := range needs {
			reply[n.stateKey()] = remoteNeedState{markerExists: true, fileSize: -1, stagingSize: -1}
		}
		return reply, nil
	}

	getR2 := func() (*r2.Client, error) {
		return nil, fmt.Errorf("r2 requested")
	}
	failed := stageArtifactNeedsForHost(database, "host-alpha", db.BackendQueueRunner, []*db.Job{consumer}, time.Second, getR2, nil)
	err = failed[consumer.ID]
	if err == nil || !strings.Contains(err.Error(), "r2 requested") {
		t.Fatalf("expected stale marker to trigger staging and fail on R2 setup, got %v", err)
	}
	if *probeCalls != 1 {
		t.Fatalf("probeCalls = %d, want 1", *probeCalls)
	}
	if len(*lastNeeds) != 1 {
		t.Fatalf("probe saw %d needs, want 1", len(*lastNeeds))
	}
	need := (*lastNeeds)[0]
	if need.markerName != "asset-trace-v1.satisfied" {
		t.Fatalf("markerName = %q, want asset marker", need.markerName)
	}
	if need.remotePath != "/tmp/project/data/trace.jsonl" {
		t.Fatalf("remotePath = %q, want target path under working dir", need.remotePath)
	}
}

// TestStageArtifactNeedsForHost_MissingProducer verifies that an unknown
// producer ID surfaces as an error rather than silently being skipped.
func TestStageArtifactNeedsForHost_MissingProducer(t *testing.T) {
	database := db.SetupTestDB(t)
	consumerID, err := db.RecordQueued(database, "host-alpha", "/tmp", "consume", "consumer")
	if err != nil {
		t.Fatalf("record consumer: %v", err)
	}
	if err := db.SetJobNeeds(database, consumerID, []string{"output/x.bin:99999"}); err != nil {
		t.Fatalf("set needs: %v", err)
	}
	consumer, err := db.GetJobByID(database, consumerID)
	if err != nil {
		t.Fatalf("get consumer: %v", err)
	}
	stubProbeRemoteNeedsState(t, nil)
	getR2 := func() (*r2.Client, error) { return &r2.Client{}, nil }
	failed := stageArtifactNeedsForHost(database, "host-alpha", db.BackendQueueRunner, []*db.Job{consumer}, time.Second, getR2, nil)
	err = failed[consumer.ID]
	if err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("expected 'not found' error, got %v", err)
	}
}

func TestEnsureQueuedJobsOnRemote(t *testing.T) {
	database := db.SetupTestDB(t)

	// Create a queued job with no LastSyncedStatus (simulates job recorded while host offline)
	dir := dispatchProjectDir(t)
	recordDispatchQueuedJob(t, database, "test-host", dir, "echo hello", "unsynced job")

	// Mock sync so rsync doesn't actually run
	t.Cleanup(srcsync.SetSyncFunc(func(host, localDir, remoteDir string, excludes []string) error {
		return nil
	}))

	// Mock SSH so AppendJobToQueue and ResolveBackend succeed
	mockSSHFunc(t, func(host, command string) (string, string, int) {
		if strings.Contains(command, "__WEFT_NO_STATE_FILE__") {
			return currentRunnerStateJSON + "\n", "", 0
		}
		return "", "", 0
	})

	ensured, contacted, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default())
	if err != nil {
		t.Fatalf("ensureQueuedJobsOnRemote: %v", err)
	}
	if ensured != 1 {
		t.Errorf("expected 1 job ensured, got %d", ensured)
	}
	if !contacted {
		t.Error("expected contacted=true")
	}
}

func TestEnsureQueuedJobsOnRemote_HoldsPinnedDispatchUntilUncordoned(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID := recordDispatchQueuedJob(t, database, "test-host", dispatchProjectDir(t), "echo hello", "pinned job")
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{Host: "test-host"}); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobBackend(database, jobID, db.BackendQueueRunner); err != nil {
		t.Fatal(err)
	}
	if err := db.SetInventoryExecutionTargetCordoned(database, "test-host", true, "planned reboot"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srcsync.SetSyncFunc(func(host, localDir, remoteDir string, excludes []string) error { return nil }))
	appendCount := 0
	mockSSHFunc(t, func(host, command string) (string, string, int) {
		if strings.Contains(command, "__WEFT_NO_STATE_FILE__") {
			return currentRunnerStateJSON + "\n", "", 0
		}
		if strings.Contains(command, `"op":"add"`) {
			appendCount++
		}
		return "", "", 0
	})

	ensured, _, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default())
	if err != nil {
		t.Fatalf("ensureQueuedJobsOnRemote while cordoned: %v", err)
	}
	if ensured != 0 || appendCount != 0 {
		t.Fatalf("cordoned dispatch ensured=%d appendCount=%d, want 0/0", ensured, appendCount)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(job.PlacementReasons, "held: host test-host cordoned (planned reboot)") {
		t.Fatalf("placement reasons = %q, missing cordon blocker", job.PlacementReasons)
	}

	if err := db.SetInventoryExecutionTargetCordoned(database, "test-host", false, ""); err != nil {
		t.Fatal(err)
	}
	ensured, _, err = ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default())
	if err != nil {
		t.Fatalf("ensureQueuedJobsOnRemote after uncordon: %v", err)
	}
	if ensured != 1 || appendCount == 0 {
		t.Fatalf("uncordoned dispatch ensured=%d appendCount=%d, want 1/positive", ensured, appendCount)
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(job.PlacementReasons, "held: host test-host cordoned (planned reboot)") {
		t.Fatalf("stale cordon blocker remains after uncordon: %q", job.PlacementReasons)
	}
}

func TestAppendJobToQueue_HoldsExplicitPinnedHostWhileCordoned(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID := recordDispatchQueuedJob(t, database, "test-host", dispatchProjectDir(t), "echo hello", "pinned job")
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{Host: "test-host"}); err != nil {
		t.Fatal(err)
	}
	if err := db.SetInventoryExecutionTargetCordoned(database, "test-host", true, "planned reboot"); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	err = appendJobToQueueWithSourceManifest(database, job, time.Second, "", "", nil, nil, func() (*r2.Client, error) {
		return nil, fmt.Errorf("unexpected R2 access")
	})
	if !errors.Is(err, ErrPinnedHostDispatchHeld) {
		t.Fatalf("append error = %v, want pinned dispatch hold", err)
	}
}

func TestHoldPinnedDispatchJobs_ClearsUnknownCordonBlockerAndDispatches(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID := recordDispatchQueuedJob(t, database, "test-host", dispatchProjectDir(t), "echo hello", "pinned job")
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{Host: "test-host"}); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobPlacementReasons(database, jobID, []string{"other placement blocker"}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	ready := holdPinnedDispatchJobsWithLookup(
		context.Background(), database, "test-host", []*db.Job{job}, slog.Default(),
		func(context.Context, *sql.DB, string) (bool, string, error) {
			return false, "", fmt.Errorf("database unavailable")
		},
	)
	if len(ready) != 0 {
		t.Fatalf("unknown-cordon dispatch candidates = %d, want none", len(ready))
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(job.PlacementReasons, func(reason string) bool {
		return strings.Contains(reason, "cordon state unknown")
	}) {
		t.Fatalf("placement reasons = %q, missing unknown-cordon blocker", job.PlacementReasons)
	}

	t.Cleanup(srcsync.SetSyncFunc(func(host, localDir, remoteDir string, excludes []string) error { return nil }))
	appendCount := 0
	mockSSHFunc(t, func(host, command string) (string, string, int) {
		if strings.Contains(command, "__WEFT_NO_STATE_FILE__") {
			return currentRunnerStateJSON + "\n", "", 0
		}
		if strings.Contains(command, `"op":"add"`) {
			appendCount++
		}
		return "", "", 0
	})
	ensured, _, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default())
	if err != nil {
		t.Fatalf("ensureQueuedJobsOnRemote after cordon becomes readable: %v", err)
	}
	if ensured != 1 || appendCount != 1 {
		t.Fatalf("readable uncordoned dispatch ensured=%d appendCount=%d, want 1/1", ensured, appendCount)
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(job.PlacementReasons, func(reason string) bool {
		return strings.Contains(reason, "cordon state unknown")
	}) {
		t.Fatalf("unknown-cordon blocker was not cleared: %q", job.PlacementReasons)
	}
	if !slices.Contains(job.PlacementReasons, "other placement blocker") {
		t.Fatalf("unrelated placement blocker was cleared: %q", job.PlacementReasons)
	}
}

func TestEnsureQueuedJobsOnRemote_DefersPayloadForIncapableRunner(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "test-host", "", "true", "payload job")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobBackend(database, jobID, db.BackendQueueRunner); err != nil {
		t.Fatal(err)
	}
	digest := strings.Repeat("a", 64)
	if err := db.InsertJobPayload(database, db.JobPayload{
		JobID: jobID, Name: "prompt", StoredPath: "payloads/" + digest,
		SizeBytes: 7, SHA256: digest, R2Key: "assets/" + digest,
	}); err != nil {
		t.Fatal(err)
	}
	appendCount := 0
	mockSSHFunc(t, func(host, command string) (string, string, int) {
		if strings.Contains(command, "__WEFT_NO_STATE_FILE__") {
			return `{"agent_version":"test-agent","queue_protocol_version":1,"pending":[],"current":null,"capabilities":[]}` + "\n", "", 0
		}
		if strings.Contains(command, `"op":"add"`) {
			appendCount++
		}
		return "", "", 0
	})

	ensured, _, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", time.Second, time.Second, slog.Default())
	if err != nil {
		t.Fatalf("ensureQueuedJobsOnRemote: %v", err)
	}
	if ensured != 0 || appendCount != 0 {
		t.Fatalf("ensured=%d appendCount=%d, want 0/0", ensured, appendCount)
	}
}

func TestEnsureR2RunnerCapabilitiesInitiatesPayloadUpgrade(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "studio", "", "true", "payload job")
	if err != nil {
		t.Fatal(err)
	}
	digest := strings.Repeat("b", 64)
	if err := db.InsertJobPayload(database, db.JobPayload{
		JobID: jobID, Name: "prompt", StoredPath: "payloads/" + digest,
		SizeBytes: 7, SHA256: digest, R2Key: "assets/" + digest,
	}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	called := false
	started, needed, err := ensureR2RunnerCapabilities(database, "studio", []*db.Job{job}, func(host string) (bool, error) {
		called = host == "studio"
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !called || !started || !needed {
		t.Fatalf("called=%v started=%v needed=%v, want true/true/true", called, started, needed)
	}
}

func TestEnsureR2RunnerCapabilitiesInitiatesNamedAssetUpgrade(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "studio", "", "true", "asset job")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobNeeds(database, jobID, []string{"asset:trace"}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	called := false
	started, needed, err := ensureR2RunnerCapabilities(database, "studio", []*db.Job{job}, func(host string) (bool, error) {
		called = host == "studio"
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !called || !started || !needed {
		t.Fatalf("called=%v started=%v needed=%v, want true/true/true", called, started, needed)
	}
}

func TestEnsureQueuedJobsOnRemote_UsesPinnedClosureAfterWorkingTreeChanges(t *testing.T) {
	database := db.SetupTestDB(t)
	workingDir := t.TempDir()
	pinHash := strings.Repeat("a", 64)
	rootHash := strings.Repeat("b", 64)
	jobID, err := RecordQueuedJob(database, QueueJobParams{
		Host:       "test-host",
		WorkingDir: workingDir,
		Command:    "cat version.txt",
		Metadata: &db.JobMetadata{Source: &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{
			Hash: pinHash,
			Roots: []db.JobSourcePinRootMetadata{{
				MountBasename: "project",
				Hash:          rootHash,
				R2Key:         "sources/v2/sha256/" + rootHash + ".tar.gz",
				Blobs: []dataplane.SourceBlob{{
					R2Key: "assets/blob", RelPath: "data/blob.bin", SHA256: strings.Repeat("c", 64),
				}},
			}},
		}}},
	})
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.SetJobBackend(database, jobID, db.BackendQueueRunner); err != nil {
		t.Fatalf("set backend: %v", err)
	}

	t.Cleanup(srcsync.SetSyncFunc(func(host, localDir, remoteDir string, excludes []string) error {
		t.Fatal("pinned job consulted the changed live working tree")
		return nil
	}))
	var addCommand string
	mockSSHFunc(t, func(host, command string) (string, string, int) {
		switch {
		case strings.Contains(command, "__WEFT_NO_STATE_FILE__"):
			return `{"agent_version":"test-agent","queue_protocol_version":1,"pending":[],"current":null}` + "\n", "", 0
		case strings.Contains(command, `"op":"add"`):
			addCommand = command
			return "", "", 0
		default:
			return "", "", 0
		}
	})

	ensured, _, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default())
	if err != nil {
		t.Fatalf("ensureQueuedJobsOnRemote: %v", err)
	}
	if ensured != 1 {
		t.Fatalf("ensured = %d, want 1", ensured)
	}
	for _, want := range []string{`"source_manifest"`, pinHash, rootHash, `"data/blob.bin"`} {
		if !strings.Contains(addCommand, want) {
			t.Fatalf("queue add command does not contain %q:\n%s", want, addCommand)
		}
	}
}

func TestEnsureQueuedJobsOnRemote_SkipsJobOnSyncFailure(t *testing.T) {
	database := db.SetupTestDB(t)

	dir := dispatchProjectDir(t)
	jobID := recordDispatchQueuedJob(t, database, "test-host", dir, "echo hello", "sync-fail job")

	// Mock sync to fail
	t.Cleanup(srcsync.SetSyncFunc(func(host, localDir, remoteDir string, excludes []string) error {
		return fmt.Errorf("rsync timeout")
	}))

	// Mock SSH — the only legitimate SSH for this test is the runner-state
	// read at the top of ensureQueuedJobsOnRemote (fetchRemoteRunnerState,
	// which both the forward and reverse reconcilers consume). Returning
	// the no-state-file sentinel makes that call a no-op so the prune pass
	// has nothing to do. Any OTHER SSH command would be a job-dispatch
	// path that shouldn't run while source sync is failing.
	mockSSHFunc(t, func(host, command string) (string, string, int) {
		if strings.Contains(command, "__WEFT_NO_STATE_FILE__") {
			return "__WEFT_NO_STATE_FILE__\n", "", 0
		}
		t.Errorf("unexpected SSH command when source sync fails: %s", command)
		return "", "", 0
	})

	ensured, _, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default())
	if err == nil {
		t.Fatal("expected ensureQueuedJobsOnRemote to surface the sync failure")
	}
	if ensured != 0 {
		t.Errorf("expected 0 jobs ensured (sync failed), got %d", ensured)
	}
	if !strings.Contains(err.Error(), fmt.Sprintf("job %s source sync failed", ids.FormatJobID(jobID))) {
		t.Fatalf("error = %q, want job-specific source sync failure", err)
	}

	// Job should still be unsynced in the database
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.LastSyncedStatus != "" {
		t.Errorf("expected LastSyncedStatus empty (unsynced), got %q", job.LastSyncedStatus)
	}
}

func TestEnsureQueuedJobsOnRemote_SkipsJobOnArtifactStagingFailure(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "test-host", "/tmp", "echo hello", "asset-needs job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.SetJobNeeds(database, jobID, []string{"asset:missing-asset"}); err != nil {
		t.Fatalf("set needs: %v", err)
	}

	t.Cleanup(srcsync.SetSyncFunc(func(host, localDir, remoteDir string, excludes []string) error {
		t.Fatal("source sync should not run when artifact staging fails first")
		return nil
	}))

	appendCount := 0
	mockSSHFunc(t, func(host, command string) (string, string, int) {
		switch {
		case strings.Contains(command, "__WEFT_NO_STATE_FILE__"):
			return "__WEFT_NO_STATE_FILE__\n", "", 0
		case strings.Contains(command, `"op":"add"`):
			appendCount++
			t.Errorf("unexpected append after artifact staging failure: %s", command)
			return "", "", 0
		default:
			return "", "", 0
		}
	})

	ensured, _, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default())
	if err == nil {
		t.Fatal("expected ensureQueuedJobsOnRemote to surface the artifact staging failure")
	}
	if ensured != 0 {
		t.Errorf("expected 0 jobs ensured (artifact staging failed), got %d", ensured)
	}
	if appendCount != 0 {
		t.Fatalf("appendCount = %d, want 0", appendCount)
	}
	if !strings.Contains(err.Error(), fmt.Sprintf("job %s artifact needs staging failed", ids.FormatJobID(jobID))) {
		t.Fatalf("error = %q, want job-specific artifact staging failure", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.LastSyncedStatus != "" {
		t.Errorf("expected LastSyncedStatus empty (unsynced), got %q", job.LastSyncedStatus)
	}

	var detail string
	if err := database.QueryRow(`
		SELECT COALESCE(detail, '')
		FROM lifecycle_events
		WHERE job_id = ? AND event_kind = ?
		ORDER BY id DESC
		LIMIT 1`, jobID, db.EventQueueDispatchFailed).Scan(&detail); err != nil {
		t.Fatalf("query lifecycle event: %v", err)
	}
	if !strings.Contains(detail, "artifact needs staging failed") {
		t.Fatalf("expected artifact staging lifecycle detail, got %q", detail)
	}
}

// TestEnsureQueuedJobsOnRemote_DefersWhenInDispatchBackoff seeds a job whose
// dispatch-failure run has already aged past the backoff threshold, with its
// most recent real attempt only seconds ago (so it is not yet eligible
// again), and verifies the pass skips it: no SSH append, no new
// EventQueueDispatchFailed row, and a EventQueueDispatchDeferred row instead
// (a deferral is not a failure — recording it as one would compound the run
// it exists to back off from).
func TestEnsureQueuedJobsOnRemote_DefersWhenInDispatchBackoff(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "test-host", "/tmp", "echo hello", "backed-off job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.SetJobNeeds(database, jobID, []string{"asset:missing-asset"}); err != nil {
		t.Fatalf("set needs: %v", err)
	}

	now := time.Now()
	runStart := now.Add(-6 * time.Minute)
	lastAttempt := now.Add(-5 * time.Second)
	if _, err := database.Exec(`UPDATE job_attempts SET queued_at = ? WHERE job_id = ?`, runStart.Unix(), jobID); err != nil {
		t.Fatalf("set queued_at: %v", err)
	}
	for _, at := range []time.Time{runStart, lastAttempt} {
		if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
			OccurredAt: at.Unix(),
			EventKind:  db.EventQueueDispatchFailed,
			JobID:      jobID,
			Detail:     "artifact needs staging failed: R2-pull inventory hosts do not yet stage producer-job --needs artifacts",
		}); err != nil {
			t.Fatalf("seed failure at %v: %v", at, err)
		}
	}

	t.Cleanup(srcsync.SetSyncFunc(func(host, localDir, remoteDir string, excludes []string) error {
		t.Fatal("source sync should not run for a job deferred by dispatch backoff")
		return nil
	}))
	mockSSHFunc(t, func(host, command string) (string, string, int) {
		switch {
		case strings.Contains(command, "__WEFT_NO_STATE_FILE__"):
			return "__WEFT_NO_STATE_FILE__\n", "", 0
		case strings.Contains(command, `"op":"add"`):
			t.Errorf("unexpected append for a job in dispatch backoff: %s", command)
			return "", "", 0
		default:
			return "", "", 0
		}
	})

	before, err := db.LatestLifecycleEventID(database)
	if err != nil {
		t.Fatalf("LatestLifecycleEventID: %v", err)
	}

	ensured, _, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default())
	if err != nil {
		t.Fatalf("ensureQueuedJobsOnRemote: %v, want nil (a deferral is not a failure)", err)
	}
	if ensured != 0 {
		t.Fatalf("ensured = %d, want 0", ensured)
	}

	events, err := db.ListLifecycleEventsAfterID(database, before, 10)
	if err != nil {
		t.Fatalf("ListLifecycleEventsAfterID: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("new events = %d, want exactly 1 (the deferral)", len(events))
	}

}

// TestEnsureQueuedJobsOnRemote_RepeatedFailuresBackOffAtIncreasingIntervals
// is the regression test for the wj8147 bug: a job whose dispatch attempt
// fails with a byte-identical error on every pass must not be re-attempted
// on every pass forever. It exercises three phases against the same
// artifact-staging failure ensureQueuedJobsOnRemote hit in production:
//
//  1. Below the backoff age threshold, every pass is a real attempt and
//     produces its own EventQueueDispatchFailed row — proving the dispatch-
//     failure dedupe trap (Change/host_sync.go recordFailure) no longer
//     collapses the event stream into ~1 row per 5 minutes.
//  2. Once the run's age crosses the threshold, the very next pass is
//     deferred rather than re-attempted, even though it is still "the next
//     pass" — this is the bug fix: dispatch stops trying every pass.
//  3. Once backoff's own delay elapses, dispatch resumes — the deferral is
//     temporary, not a permanent give-up.
func TestEnsureQueuedJobsOnRemote_RepeatedFailuresBackOffAtIncreasingIntervals(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "test-host", "/tmp", "echo hello", "wj8147-like job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.SetJobNeeds(database, jobID, []string{"asset:missing-asset"}); err != nil {
		t.Fatalf("set needs: %v", err)
	}
	// db.DispatchRunFloor falls back to CreatedAt when QueuedAt is unset;
	// backdate it so phase 2's backdated failure event isn't excluded by
	// the run query's floor filter.
	if _, err := database.Exec(`UPDATE job_attempts SET queued_at = ? WHERE job_id = ?`,
		time.Now().Add(-time.Hour).Unix(), jobID); err != nil {
		t.Fatalf("backdate queued_at: %v", err)
	}

	t.Cleanup(srcsync.SetSyncFunc(func(host, localDir, remoteDir string, excludes []string) error {
		t.Fatal("source sync should not run when artifact staging fails first")
		return nil
	}))
	appendCount := 0
	mockSSHFunc(t, func(host, command string) (string, string, int) {
		switch {
		case strings.Contains(command, "__WEFT_NO_STATE_FILE__"):
			return "__WEFT_NO_STATE_FILE__\n", "", 0
		case strings.Contains(command, `"op":"add"`):
			appendCount++
			return "", "", 0
		default:
			return "", "", 0
		}
	})

	failedCount := func() int {
		t.Helper()
		var n int
		if err := database.QueryRow(`SELECT COUNT(*) FROM lifecycle_events WHERE job_id = ? AND event_kind = ?`,
			jobID, db.EventQueueDispatchFailed).Scan(&n); err != nil {
			t.Fatalf("count failed events: %v", err)
		}
		return n
	}
	backoffCount := func() int {
		t.Helper()
		var n int
		if err := database.QueryRow(`SELECT COUNT(*) FROM lifecycle_events WHERE job_id = ? AND event_kind = ?`,
			jobID, db.EventQueueDispatchBackoff).Scan(&n); err != nil {
			t.Fatalf("count backoff events: %v", err)
		}
		return n
	}

	// Phase 1: age well under the 5-minute threshold. Three passes in a
	// row, each a real attempt.
	for i := 1; i <= 3; i++ {
		if _, _, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default()); err == nil {
			t.Fatalf("pass %d: expected the artifact staging failure to surface", i)
		}
		if got := failedCount(); got != i {
			t.Fatalf("pass %d: failed events = %d, want %d (dedupe must not collapse consecutive identical failures)", i, got, i)
		}
	}
	if appendCount != 0 {
		t.Fatalf("appendCount = %d, want 0 (staging never succeeded)", appendCount)
	}

	// Phase 2: age the run's earliest recorded failure past the 5-minute
	// threshold, leaving the run's most recent event (from phase 1) as-is —
	// i.e. simulate that real time has passed since the last pass. The next
	// pass must defer rather than attempt again.
	if _, err := database.Exec(`
		UPDATE lifecycle_events
		   SET occurred_at = ?
		 WHERE job_id = ? AND event_kind = ?
		   AND id = (SELECT MIN(id) FROM lifecycle_events WHERE job_id = ? AND event_kind = ?)`,
		time.Now().Add(-6*time.Minute).Unix(), jobID, db.EventQueueDispatchFailed, jobID, db.EventQueueDispatchFailed,
	); err != nil {
		t.Fatalf("backdate run start: %v", err)
	}

	if _, _, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default()); err != nil {
		t.Fatalf("pass 4 (should defer): %v, want nil (a deferral is not a failure)", err)
	}
	if got := failedCount(); got != 3 {
		t.Fatalf("failed events after pass 4 = %d, want still 3 (deferred, not attempted)", got)
	}
	if got := backoffCount(); got != 1 {
		t.Fatalf("backoff events after pass 4 = %d, want 1", got)
	}

	// Phase 3: advance time past the backoff delay (bounded by the cap) with
	// no further attempts recorded — exactly what phase 2's deferral
	// guarantees. Dispatch must resume.
	if _, err := database.Exec(`
		UPDATE lifecycle_events
		   SET occurred_at = occurred_at - ?
		 WHERE job_id = ?`,
		int64((2 * DispatchBackoffCap).Seconds()), jobID,
	); err != nil {
		t.Fatalf("advance clock past backoff: %v", err)
	}

	if _, _, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default()); err == nil {
		t.Fatal("pass 5 (backoff elapsed): expected the artifact staging failure to surface again")
	}
	if got := failedCount(); got != 4 {
		t.Fatalf("failed events after pass 5 = %d, want 4 (dispatch resumed)", got)
	}
}

func TestEnsureQueuedJobsOnRemote_SourceSyncFailureSkipsSameDirJobs(t *testing.T) {
	database := db.SetupTestDB(t)
	workingDir := dispatchProjectDir(t)

	jobID1 := recordDispatchQueuedJob(t, database, "test-host", workingDir, "echo one", "sync-fail one")
	jobID2 := recordDispatchQueuedJob(t, database, "test-host", workingDir, "echo two", "sync-fail two")

	syncCalls := 0
	t.Cleanup(srcsync.SetSyncFunc(func(host, localDir, remoteDir string, excludes []string) error {
		syncCalls++
		return fmt.Errorf("rsync timeout")
	}))

	appendCount := 0
	mockSSHFunc(t, func(host, command string) (string, string, int) {
		switch {
		case strings.Contains(command, "__WEFT_NO_STATE_FILE__"):
			return "__WEFT_NO_STATE_FILE__\n", "", 0
		case strings.Contains(command, `"op":"add"`):
			appendCount++
			t.Errorf("unexpected append after source sync failure: %s", command)
			return "", "", 0
		default:
			return "", "", 0
		}
	})

	ensured, _, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default())
	if err == nil {
		t.Fatal("expected ensureQueuedJobsOnRemote to surface the sync failure")
	}
	if ensured != 0 {
		t.Errorf("expected 0 jobs ensured (sync failed), got %d", ensured)
	}
	if syncCalls != 1 {
		t.Fatalf("syncCalls = %d, want 1 for shared working dir", syncCalls)
	}
	if appendCount != 0 {
		t.Fatalf("appendCount = %d, want 0", appendCount)
	}
	for _, jobID := range []int64{jobID1, jobID2} {
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			t.Fatalf("get job %d: %v", jobID, err)
		}
		if job.LastSyncedStatus != "" {
			t.Errorf("job %d LastSyncedStatus = %q, want empty", jobID, job.LastSyncedStatus)
		}
	}
}

func TestEnsureQueuedJobsOnRemote_SourceSyncLeaseContentionDefers(t *testing.T) {
	database := db.SetupTestDB(t)
	workingDir := t.TempDir()

	jobID, err := db.RecordQueued(database, "test-host", workingDir, "echo hello", "sync-busy job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}

	remoteDir := workingDir
	scope := sourceSyncLeaseScope("test-host", remoteDir)
	acquired, err := db.AcquireAutoLease(t.Context(), database, scope, "other-source-sync", sourceSyncLeaseTTL)
	if err != nil || !acquired {
		t.Fatalf("seed source sync lease: acquired=%v err=%v", acquired, err)
	}

	syncCalls := 0
	t.Cleanup(srcsync.SetSyncFunc(func(host, localDir, remoteDir string, excludes []string) error {
		syncCalls++
		t.Fatal("source sync should not run while another caller holds the lease")
		return nil
	}))

	appendCount := 0
	mockSSHFunc(t, func(host, command string) (string, string, int) {
		switch {
		case strings.Contains(command, "__WEFT_NO_STATE_FILE__"):
			return "__WEFT_NO_STATE_FILE__\n", "", 0
		case strings.Contains(command, `"op":"add"`):
			appendCount++
			t.Errorf("unexpected append while source sync is already in flight: %s", command)
			return "", "", 0
		default:
			return "", "", 0
		}
	})

	ensured, contacted, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default())
	if err != nil {
		t.Fatalf("ensureQueuedJobsOnRemote: %v", err)
	}
	if ensured != 0 {
		t.Errorf("ensured = %d, want 0", ensured)
	}
	if !contacted {
		t.Error("contacted = false, want true after the runner-state probe reached the host")
	}
	if syncCalls != 0 {
		t.Fatalf("syncCalls = %d, want 0", syncCalls)
	}
	if appendCount != 0 {
		t.Fatalf("appendCount = %d, want 0", appendCount)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.LastSyncedStatus != "" {
		t.Errorf("LastSyncedStatus = %q, want empty", job.LastSyncedStatus)
	}
}

func TestSourceSyncLeaseTTLTracksLongSourceTimeout(t *testing.T) {
	if got := sourceSyncLeaseTTLFor(5 * time.Second); got != sourceSyncLeaseTTL {
		t.Fatalf("short timeout TTL = %s, want default %s", got, sourceSyncLeaseTTL)
	}
	if got := sourceSyncLeaseTTLFor(10 * time.Minute); got != 11*time.Minute {
		t.Fatalf("long timeout TTL = %s, want 11m", got)
	}
}

// TestEffectiveSourceSyncTimeout guards against the regression where source
// rsync inherited the few-second SSH status-probe Timeout. The daemon host-sync
// worker passes a 5s Timeout and leaves SourceTimeout unset; before the fix that
// SIGKILL'd source rsync mid-connect, blocking the job with "source sync failed:
// ... timed out after 5s". Source sync must instead get the source-sync default.
func TestEffectiveSourceSyncTimeout(t *testing.T) {
	// Unset SourceTimeout must not fall back to the short status Timeout.
	got := effectiveSourceSyncTimeout(HostSyncOptions{Timeout: 5 * time.Second})
	if got != defaultSourceSyncTimeout {
		t.Fatalf("unset SourceTimeout with 5s Timeout = %s, want source default %s", got, defaultSourceSyncTimeout)
	}
	if got <= 5*time.Second {
		t.Fatalf("source sync budget %s is too short to survive SSH connect setup", got)
	}

	// An explicit SourceTimeout is honored verbatim (the syncorch path sets it).
	if got := effectiveSourceSyncTimeout(HostSyncOptions{Timeout: 5 * time.Second, SourceTimeout: 30 * time.Second}); got != 30*time.Second {
		t.Fatalf("explicit SourceTimeout = %s, want 30s", got)
	}
}

func TestSyncHost_SurfacesQueueDispatchFailure(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "test-host", "/tmp", "echo hello", "sync-fail job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}

	t.Cleanup(srcsync.SetSyncFunc(func(host, localDir, remoteDir string, excludes []string) error {
		return fmt.Errorf("rsync timeout")
	}))

	mockSSHFunc(t, func(host, command string) (string, string, int) {
		return "", "", 0
	})

	result, err := SyncHost(database, "test-host", HostSyncOptions{Timeout: time.Second}, nil)
	if err != nil {
		t.Fatalf("SyncHost: %v", err)
	}
	if result.QueueDispatchError == "" {
		t.Fatal("expected QueueDispatchError to be populated")
	}
	if !strings.Contains(result.QueueDispatchError, fmt.Sprintf("job %s source sync failed", ids.FormatJobID(jobID))) {
		t.Fatalf("QueueDispatchError = %q, want job-specific source sync failure", result.QueueDispatchError)
	}
	if result.Updated != 0 {
		t.Fatalf("Updated = %d, want 0", result.Updated)
	}
}

func TestDeferredRentalQueueEditRemainsPendingWhileUnreachable(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "vastai:771236"
	jobID, err := db.RecordQueued(database, host, t.TempDir(), "true", "queued rental edit")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil || job.LatestRunID == nil || job.HasInventoryHost() {
		t.Fatalf("rental queued fixture: %+v, %v", job, err)
	}
	previous := loadQueueConfig
	loadQueueConfig = func() (*config.Config, error) { return &config.Config{}, nil }
	t.Cleanup(func() { loadQueueConfig = previous })
	mockSSHFunc(t, func(string, string) (string, string, int) {
		return "", "ssh: connect to host fixture port 22: Connection refused", 255
	})
	result, err := RequestQueueUpdate(database, job, ExecuteOptions{Timeout: time.Second})
	if err != nil || !result.Success || !result.Deferred {
		t.Fatalf("offline edit: %+v, %v", result, err)
	}
	before, err := db.GetDeferredOperations(database, host)
	if err != nil || len(before) != 1 {
		t.Fatalf("accepted edit intent: %+v, %v", before, err)
	}
	if _, err := ProcessDeferredQueueOps(database, host, time.Second); err != nil {
		t.Fatal(err)
	}
	after, err := db.GetDeferredOperations(database, host)
	if err != nil || len(after) != 1 || after[0].ID != before[0].ID || after[0].Payload != before[0].Payload {
		t.Fatalf("offline rental edit was discarded unapplied: before=%+v after=%+v err=%v", before, after, err)
	}
}

func TestSyncHostLegacyQueuedUpdateDoesNotBlockActiveReconciliation(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "studio"
	legacyID, err := db.RecordQueued(database, host, "/tmp", "echo legacy", "legacy queued edit")
	if err != nil {
		t.Fatal(err)
	}
	healthyID, err := db.RecordQueued(database, host, "/tmp", "echo healthy", "independent active job")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{legacyID, healthyID} {
		if err := db.UpdateLastSyncedStatus(database, id, db.StatusQueued); err != nil {
			t.Fatal(err)
		}
	}
	legacy, err := db.GetJobByID(database, legacyID)
	if err != nil {
		t.Fatal(err)
	}
	if err := ensureDeferredQueueOp(database, legacy, db.OpUpdateQueuedJob); err != nil {
		t.Fatal(err)
	}
	healthy, err := db.GetJobByID(database, healthyID)
	if err != nil || healthy == nil || healthy.LatestRunID == nil {
		t.Fatalf("healthy attempt: %+v, %v", healthy, err)
	}
	runID := *healthy.LatestRunID
	startedAt := time.Now().Add(-time.Minute).Unix()
	originalLoad, originalStore := loadQueueConfig, newInventoryQueueStore
	t.Cleanup(func() {
		loadQueueConfig, newInventoryQueueStore = originalLoad, originalStore
	})
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{
			host: {QueueTransport: queueTransportR2Pull},
		}}, nil
	}
	stateKey, err := inventoryqueue.StateKey(host)
	if err != nil {
		t.Fatal(err)
	}
	state, err := json.Marshal(inventoryqueue.State{
		Version: inventoryqueue.Version, Host: host, UpdatedAt: time.Now(),
		Runner: opsqueue.RunnerState{
			Pending: []int64{legacyID},
			Running: map[string]opsqueue.RunnerJobState{
				fmt.Sprint(healthyID): {RunID: runID, StartedAt: startedAt},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	store := &fakeInventoryQueueStore{objects: map[string][]byte{stateKey: state}}
	newInventoryQueueStore = func() (inventoryQueueStore, error) { return store, nil }
	mockSSHFunc(t, func(string, string) (string, string, int) {
		t.Fatal("R2 status reconciliation attempted SSH")
		return "", "", 1
	})

	result, err := SyncHost(database, host, HostSyncOptions{
		Mode: SyncModeStatus, UseBatchSync: true, SkipSamples: true, Timeout: time.Second,
	}, nil)
	if err != nil {
		t.Fatalf("legacy queue intent aborted unrelated host reconciliation: %v", err)
	}
	if !strings.Contains(result.QueueDispatchError, ids.FormatJobID(legacyID)) {
		t.Fatalf("unbound intent was not surfaced in queue diagnostics: %+v", result)
	}
	observed, err := db.GetJobByID(database, healthyID)
	if err != nil || observed == nil || observed.Status != db.StatusRunning ||
		observed.StartTime != startedAt || observed.LatestRunID == nil || *observed.LatestRunID != runID {
		t.Fatalf("independent attempt did not reconcile from observed runner state: %+v, %v", observed, err)
	}
	pending, err := db.GetDeferredOperations(database, host)
	if err != nil || len(pending) != 1 || pending[0].JobID != legacyID ||
		pending[0].Operation != db.OpUpdateQueuedJob || pending[0].Payload != "" {
		t.Fatalf("legacy intent was dropped or guessed into another attempt: %+v, %v", pending, err)
	}
}

func TestEnsureQueuedJobsOnRemote_SkipsAlreadySynced(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "test-host", "/tmp", "echo hello", "synced job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}

	// Mark as already synced
	if err := db.UpdateLastSyncedStatus(database, jobID, db.StatusQueued); err != nil {
		t.Fatalf("update last synced status: %v", err)
	}

	// No SSH mock needed — should skip without making SSH calls
	ensured, contacted, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default())
	if err != nil {
		t.Fatalf("ensureQueuedJobsOnRemote: %v", err)
	}
	if ensured != 0 {
		t.Errorf("expected 0 jobs ensured (already synced), got %d", ensured)
	}
	if contacted {
		t.Error("expected contacted=false for already synced")
	}
}

func TestEnsureQueuedJobsOnRemote_RedispatchesSyncedQueuedJobWithMissingPayload(t *testing.T) {
	database := db.SetupTestDB(t)

	workingDir := dispatchProjectDir(t)
	jobID := recordDispatchQueuedJob(t, database, "test-host", workingDir, "echo hello", "synced missing payload")
	if err := db.SetJobBackend(database, jobID, db.BackendQueueRunner); err != nil {
		t.Fatalf("set backend: %v", err)
	}
	if err := db.UpdateLastSyncedStatus(database, jobID, db.StatusQueued); err != nil {
		t.Fatalf("update last synced status: %v", err)
	}

	t.Cleanup(srcsync.SetSyncFunc(func(host, localDir, remoteDir string, excludes []string) error {
		return nil
	}))

	appendCount := 0
	mockSSHFunc(t, func(host, command string) (string, string, int) {
		switch {
		case strings.Contains(command, "__WEFT_NO_STATE_FILE__"):
			return fmt.Sprintf(`{"agent_version":"test-agent","queue_protocol_version":1,"pending":[%d],"current":null}`, jobID) + "\n", "", 0
		case strings.Contains(command, "job-${id}.json"):
			return fmt.Sprintf("%d\tMISSING\n", jobID), "", 0
		case strings.Contains(command, `"op":"add"`):
			appendCount++
			if !strings.Contains(command, fmt.Sprintf(`"id":%d`, jobID)) {
				t.Fatalf("append command missing job id: %s", command)
			}
			return "", "", 0
		default:
			return "", "", 0
		}
	})

	ensured, contacted, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default())
	if err != nil {
		t.Fatalf("ensureQueuedJobsOnRemote: %v", err)
	}
	if ensured != 1 {
		t.Fatalf("ensured = %d, want 1", ensured)
	}
	if !contacted {
		t.Fatal("contacted = false, want true")
	}
	if appendCount != 1 {
		t.Fatalf("appendCount = %d, want 1", appendCount)
	}
}

// TestEnsureQueuedJobsOnRemote_DoesNotRedispatchDispatchStillInFlight is the
// regression for the studio re-dispatch loop (wj8973 took 16 identical add
// commands in 33 minutes for one attempt). Weft appends the add to the queue
// and the runner materializes the payload only when it consumes that command.
// Between those two moments the payload probe truthfully reports MISSING, and
// reading that as "the runner lost the job" resets the durable dispatch and
// re-appends it — forever, since every pass re-observes the same gap.
//
// The observable contract: while the last observed cursor does not confirm
// weft's last re-dispatch, no new add command is sent and last_synced_status
// survives; a deferral records the uncertainty. Once a later cursor passes
// that instant, absence can be acted on and the job is re-dispatched.
func TestEnsureQueuedJobsOnRemote_DoesNotRedispatchDispatchStillInFlight(t *testing.T) {
	workingDir := dispatchProjectDir(t)
	redispatchedAt := time.Now().Add(-2 * time.Minute)

	// cursorOffset shifts the observed command cursor relative to weft's
	// recorded re-dispatch: behind it consumption is unconfirmed; past it the
	// snapshot confirms the runner applied every command weft sent.
	run := func(t *testing.T, cursorOffset time.Duration) (appendCount, redispatchMarkers int, deferral string) {
		t.Helper()
		database := db.SetupTestDB(t)
		jobID := recordDispatchQueuedJob(t, database, "test-host", workingDir, "echo hello", "in-flight dispatch")
		if err := db.SetJobBackend(database, jobID, db.BackendQueueRunner); err != nil {
			t.Fatalf("set backend: %v", err)
		}
		if err := db.UpdateLastSyncedStatus(database, jobID, db.StatusQueued); err != nil {
			t.Fatalf("update last synced status: %v", err)
		}
		// Weft already reset and re-appended this job two minutes ago.
		if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
			EventKind:  db.EventQueueDispatchDeferred,
			JobID:      jobID,
			OccurredAt: redispatchedAt.Unix(),
			Detail:     redispatchPublicationMissingDetail,
		}); err != nil {
			t.Fatalf("record prior re-dispatch: %v", err)
		}

		t.Cleanup(srcsync.SetSyncFunc(func(host, localDir, remoteDir string, excludes []string) error {
			return nil
		}))
		cursor := redispatchedAt.Add(cursorOffset).UTC().Format(time.RFC3339Nano)
		mockSSHFunc(t, func(host, command string) (string, string, int) {
			switch {
			case strings.Contains(command, "__WEFT_NO_STATE_FILE__"):
				return fmt.Sprintf(`{"agent_version":"test-agent","queue_protocol_version":1,"cursor":%q,"pending":[%d],"current":null}`, cursor, jobID) + "\n", "", 0
			case strings.Contains(command, "job-${id}.json"):
				// The add command has not been consumed yet, so no payload
				// file exists for it.
				return fmt.Sprintf("%d\tMISSING\n", jobID), "", 0
			case strings.Contains(command, `"op":"add"`):
				appendCount++
				return "", "", 0
			default:
				return "", "", 0
			}
		})

		if _, _, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default()); err != nil {
			t.Fatalf("ensureQueuedJobsOnRemote: %v", err)
		}
		events, err := db.ListLifecycleEvents(context.Background(), database, db.LifecycleEventFilter{
			JobID: jobID, Kind: db.EventQueueDispatchDeferred, Limit: 10,
		})
		if err != nil {
			t.Fatalf("list deferrals: %v", err)
		}
		for _, event := range events {
			if event.Detail == redispatchPublicationMissingDetail {
				redispatchMarkers++
			} else if deferral == "" {
				deferral = event.Detail
			}
		}
		return appendCount, redispatchMarkers, deferral
	}

	t.Run("last observed cursor does not confirm the previous dispatch", func(t *testing.T) {
		appendCount, redispatchMarkers, _ := run(t, -30*time.Second)
		if appendCount != 0 {
			t.Errorf("appendCount = %d, want 0: unknown cursor evidence must not trigger another dispatch", appendCount)
		}
		if redispatchMarkers != 1 {
			t.Errorf("recorded re-dispatches = %d, want 1 (only the pre-existing one): unknown cursor evidence reset and re-appended the durable dispatch", redispatchMarkers)
		}
	})

	t.Run("runner consumed it and still lacks the job", func(t *testing.T) {
		appendCount, redispatchMarkers, _ := run(t, time.Second)
		if appendCount != 1 {
			t.Errorf("appendCount = %d, want 1: a genuinely lost job was not recovered", appendCount)
		}
		if redispatchMarkers != 2 {
			t.Errorf("recorded re-dispatches = %d, want 2: the recovery was not recorded", redispatchMarkers)
		}
	})
}

func TestEnsureQueuedJobsOnRemote_SkipsPendingStatus(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "test-host", "/tmp", "echo hello", "pending job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}

	// Set a pending status (e.g., pending cancel)
	cancelStatus := db.StatusCanceled
	if err := db.SetPendingStatus(database, jobID, cancelStatus); err != nil {
		t.Fatalf("set pending status: %v", err)
	}

	ensured, contacted, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default())
	if err != nil {
		t.Fatalf("ensureQueuedJobsOnRemote: %v", err)
	}
	if ensured != 0 {
		t.Errorf("expected 0 jobs ensured (has pending status), got %d", ensured)
	}
	if contacted {
		t.Error("expected contacted=false for pending status")
	}
}

func TestProcessDeferredQueueOps_RemoveQueued(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "test-host", "/tmp", "echo hello", "queued job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.AddDeferredOperation(database, "test-host", db.OpRemoveQueued, jobID, ""); err != nil {
		t.Fatalf("add deferred op: %v", err)
	}
	if err := db.MoveQueuedJobToUnplaced(database, jobID); err != nil {
		t.Fatalf("MoveQueuedJobToUnplaced: %v", err)
	}

	callCount := 0
	mockSSHFunc(t, func(host, command string) (string, string, int) {
		callCount++
		return "", "", 0
	})

	result, err := ProcessDeferredQueueOps(database, "test-host", 5*time.Second)
	if err != nil {
		t.Fatalf("ProcessDeferredQueueOps: %v", err)
	}
	if !result.HostContacted {
		t.Error("expected HostContacted to be true")
	}
	if callCount == 0 {
		t.Error("expected remote cleanup SSH command")
	}
	pending, err := db.HasPendingOperation(database, jobID, db.OpRemoveQueued)
	if err != nil {
		t.Fatalf("HasPendingOperation: %v", err)
	}
	if pending {
		t.Error("expected remove_queued deferred op to be cleared")
	}
}

func TestEnsureHFInputsAvailable_DownloadsMissingHFAsset(t *testing.T) {
	database := db.SetupTestDB(t)
	scanCount := 0

	mockSSHFunc(t, func(host, command string) (string, string, int) {
		if host != "test-host" {
			t.Fatalf("unexpected host %q", host)
		}
		switch {
		case strings.Contains(command, "df -Pk"):
			return "20971520\n", "", 0
		// Daemonized download path (runDetachedRemoteCommand in
		// internal/dataloc/download.go): the spawn issues a `nohup ...
		// cmd.sh ...` invocation; each poll calls
		// `if [ -f "$D/status" ]`. The test cares about the request
		// completing, not what the download actually did — return OK to
		// spawn, STATUS=0 to the first poll.
		case strings.Contains(command, "nohup") && strings.Contains(command, "cmd.sh"):
			return "OK\n", "", 0
		case strings.Contains(command, `if [ -f "$D/status" ]`):
			return "STATUS=0\n---STDERR---\n", "", 0
		case strings.Contains(command, "$_hfdl download --repo-type model"):
			return "", "", 0
		case strings.Contains(command, "du -sb"), strings.Contains(command, "ls -1d"):
			scanCount++
			if scanCount >= 2 {
				return "2048\tok\t/home/test/.cache/huggingface/hub/models--bert-base-uncased\n", "", 0
			}
			return "", "", 0
		default:
			return "", "", 0
		}
	})
	t.Cleanup(dataloc.SetDetachedPollIntervalForTest(time.Millisecond))

	if _, err := ensureHFInputsAvailable(database, "test-host", []string{"hf:bert-base-uncased"}, nil, 5*time.Second); err != nil {
		t.Fatalf("ensureHFInputsAvailable: %v", err)
	}

	entries, err := dataloc.FindAssetHosts(context.Background(), database, dataloc.DataAsset{Kind: dataloc.AssetHFModel, ID: "bert-base-uncased"})
	if err != nil {
		t.Fatalf("FindAssetHosts: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("got %d entries, want 1", len(entries))
	}
	if entries[0].Host != "test-host" {
		t.Fatalf("host = %q, want test-host", entries[0].Host)
	}
}

func TestEnsureHFInputsAvailable_FallsBackAfterDonorConnectionFailure(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Cleanup(inventory.SetHosts([]inventory.HostSpec{{
		Name: "target-host", HFCacheDir: "/home/test/.cache/huggingface/hub",
	}}))
	asset := dataloc.DataAsset{Kind: dataloc.AssetHFModel, ID: "bert-base-uncased"}
	if err := dataloc.RecordAsset(database, dataloc.HostDataEntry{
		Host: "donor-host", Asset: asset,
		Path: "/donor/cache/hub/models--bert-base-uncased", SizeBytes: 2048,
		LastSeen: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	scanCount := 0
	donorCalls := 0
	mockSSHFunc(t, func(host, command string) (string, string, int) {
		if host == "donor-host" {
			donorCalls++
			return "", "ssh: connect to host target-host port 22: Operation timed out", 255
		}
		if host != "target-host" {
			t.Fatalf("unexpected host %q", host)
		}
		switch {
		case strings.Contains(command, "df -Pk"):
			return "20971520\n", "", 0
		case strings.Contains(command, "nohup") && strings.Contains(command, "cmd.sh"):
			return "OK\n", "", 0
		case strings.Contains(command, `if [ -f "$D/status" ]`):
			return "STATUS=0\n---STDERR---\n", "", 0
		case strings.Contains(command, "du -sb"), strings.Contains(command, "ls -1d"):
			scanCount++
			if scanCount >= 2 {
				return "2048\tok\t/home/test/.cache/huggingface/hub/models--bert-base-uncased\n", "", 0
			}
			return "", "", 0
		default:
			return "", "", 0
		}
	})
	t.Cleanup(dataloc.SetDetachedPollIntervalForTest(time.Millisecond))

	if _, err := ensureHFInputsAvailable(database, "target-host", []string{"hf:bert-base-uncased"}, nil, 5*time.Second); err != nil {
		t.Fatalf("ensureHFInputsAvailable: %v", err)
	}
	if donorCalls == 0 {
		t.Fatal("prestage donor was not attempted")
	}
	entries, err := dataloc.FindAssetHosts(context.Background(), database, asset)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(entries, func(entry dataloc.HostDataEntry) bool {
		return entry.Host == "target-host"
	}) {
		t.Fatalf("target asset entry missing after fallback: %+v", entries)
	}
}

func TestHFInputStageTimeout(t *testing.T) {
	if got := hfInputStageTimeout(0); got != minHFInputStageTimeout {
		t.Fatalf("hfInputStageTimeout(0) = %s, want %s", got, minHFInputStageTimeout)
	}
	if got := hfInputStageTimeout(30 * time.Second); got != minHFInputStageTimeout {
		t.Fatalf("hfInputStageTimeout(30s) = %s, want %s", got, minHFInputStageTimeout)
	}
	longTimeout := 15 * time.Minute
	if got := hfInputStageTimeout(longTimeout); got != longTimeout {
		t.Fatalf("hfInputStageTimeout(15m) = %s, want %s", got, longTimeout)
	}
}

func TestFindExistingScpToRemote(t *testing.T) {
	if _, err := exec.LookPath("pgrep"); err != nil {
		t.Skip("pgrep not on PATH; skipping")
	}

	// Start a long-running placeholder process whose command line will
	// match the regex pgrep expects. It needs to look enough like a
	// real scp invocation to satisfy the `scp .*<host>:<path>` pattern.
	// `sleep` with a tagged comment in argv works on macOS and Linux.
	const remoteHost = "test-fake-host-9f3a"
	const remotePath = "/tmp/weft-pid-check-fixture/file.bin"
	cmd := exec.Command("sh", "-c", fmt.Sprintf("exec -a 'scp -q /tmp/x %s:%s.weft-staging' sleep 30", remoteHost, remotePath))
	if err := cmd.Start(); err != nil {
		t.Fatalf("start placeholder: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	})

	// pgrep argv visibility on macOS sometimes lags briefly after exec;
	// poll a couple times.
	var found []int
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		found = findExistingScpToRemote(remoteHost, remotePath+".weft-staging")
		if len(found) > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(found) == 0 {
		t.Skip("pgrep didn't match the placeholder argv (platform shell limitation); fixture-side issue, not a code regression")
	}

	// Negative case: a different remote host should not match.
	if pids := findExistingScpToRemote("totally-different-host", remotePath+".weft-staging"); len(pids) > 0 {
		t.Errorf("findExistingScpToRemote returned %v for unrelated host", pids)
	}
}

// An input inferred from the command line (best-effort) that can never be
// staged — here an agent harness's `--model provider/model` selector that
// has the shape of an HF repo id — must not hold its job back: the job is
// dispatched without it, as the cloud agent does. A declared input with the
// same failure still blocks dispatch (wb173).
func TestEnsureQueuedJobsOnRemote_BestEffortInputStagingFailureDoesNotBlockDispatch(t *testing.T) {
	const input = "hf:zhipu-coding-plan/glm-5.3-flash"
	cases := []struct {
		name         string
		bestEffort   bool
		wantEnsured  int
		wantAppended int
	}{
		{name: "inferred input is skipped", bestEffort: true, wantEnsured: 1, wantAppended: 1},
		{name: "declared input blocks", bestEffort: false, wantEnsured: 0, wantAppended: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID, err := db.RecordQueued(database, "test-host", "", "omp --model zhipu-coding-plan/glm-5.3-flash --print hi", "agent job")
			if err != nil {
				t.Fatalf("record queued job: %v", err)
			}
			if err := db.SetJobInputs(database, jobID, []string{input}); err != nil {
				t.Fatalf("set inputs: %v", err)
			}
			if tc.bestEffort {
				if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{BestEffortInputs: []string{input}}); err != nil {
					t.Fatalf("set metadata: %v", err)
				}
			}

			appended := 0
			mockSSHFunc(t, func(host, command string) (string, string, int) {
				switch {
				case strings.Contains(command, "__WEFT_NO_STATE_FILE__"):
					return currentRunnerStateJSON + "\n", "", 0
				case strings.Contains(command, `"op":"add"`):
					appended++
					return "", "", 0
				case strings.Contains(command, "df -Pk"):
					return "20971520\n", "", 0
				case strings.Contains(command, "nohup") && strings.Contains(command, "cmd.sh"):
					return "OK\n", "", 0
				case strings.Contains(command, `if [ -f "$D/status" ]`):
					return "STATUS=1\n---STDERR---\nError: Model 'zhipu-coding-plan/glm-5.3-flash' not found.\n", "", 0
				default:
					return "", "", 0
				}
			})
			t.Cleanup(dataloc.SetDetachedPollIntervalForTest(time.Millisecond))

			ensured, _, err := ensureQueuedJobsOnRemote(context.Background(), database, "test-host", 5*time.Second, 5*time.Second, slog.Default())
			if ensured != tc.wantEnsured {
				t.Fatalf("ensured = %d (err %v), want %d", ensured, err, tc.wantEnsured)
			}
			if appended != tc.wantAppended {
				t.Fatalf("queue appends = %d, want %d", appended, tc.wantAppended)
			}
			if tc.bestEffort && err != nil {
				t.Fatalf("unexpected dispatch error for a best-effort input: %v", err)
			}
			if !tc.bestEffort && err == nil {
				t.Fatal("required input preparation failed without blocking dispatch")
			}
		})
	}
}

func TestQueuedSlurmDoesNotSubmitNeedInvalidatedBySourceSync(t *testing.T) {
	for _, remove := range []bool{true, false} {
		name := "same_size_overwrite"
		if remove {
			name = "deleted_input"
		}
		t.Run(name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			workingDir := dispatchProjectDir(t)
			home := t.TempDir()
			t.Setenv("HOME", home)
			target := filepath.Join(workingDir, "input", "probe.bin")
			published := []byte("artifact")
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(target, published, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := db.UpsertNamedAsset(database, db.NamedAsset{
				Name: "slurm-source-input", ContentHash: fmt.Sprintf("%x", sha256.Sum256(published)),
				SizeBytes: int64(len(published)), TargetPath: "input/probe.bin",
			}); err != nil {
				t.Fatal(err)
			}
			jobID := recordDispatchQueuedJob(t, database, "host-alpha", workingDir, "cat input/probe.bin", "")
			if err := db.SetJobBackend(database, jobID, db.BackendSlurm); err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobNeeds(database, jobID, []string{"asset:slurm-source-input"}); err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			pending, err := collectPendingNeeds(database, job, false)
			if err != nil || len(pending) != 1 {
				t.Fatalf("fixture needs: %+v, %v", pending, err)
			}
			logs := filepath.Join(home, ".cache", "weft", "logs")
			if err := os.MkdirAll(logs, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(logs, pending[0].markerName), []byte("0\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			acquired, err := db.AcquireAutoLease(t.Context(), database, needsStageLeaseScope("host-alpha", pending[0].markerName), "other-stager", needsStageLeaseTTL)
			if err != nil || !acquired {
				t.Fatalf("fixture staging owner: acquired=%v err=%v", acquired, err)
			}
			oldLoad := loadQueueConfig
			loadQueueConfig = func() (*config.Config, error) { return &config.Config{}, nil }
			t.Cleanup(func() { loadQueueConfig = oldLoad })
			t.Cleanup(srcsync.SetSyncFunc(func(string, string, string, []string) error {
				if remove {
					return os.Remove(target)
				}
				return os.WriteFile(target, []byte("modified"), 0o600)
			}))
			submitted := 0
			var submittedBytes []byte
			mockSSHFunc(t, func(_ string, command string) (string, string, int) {
				switch {
				case strings.Contains(command, "__WEFT_NO_STATE_FILE__"):
					return currentRunnerStateJSON + "\n", "", 0
				case strings.Contains(command, "statsz()"):
					probe := exec.Command("sh", "-c", command)
					probe.Dir = home
					out, err := probe.CombinedOutput()
					if err != nil {
						return "", string(out), 1
					}
					return string(out), "", 0
				case strings.Contains(command, "sbatch"):
					submitted++
					submittedBytes, _ = os.ReadFile(target)
					return "Submitted batch job 12345\n", "", 0
				default:
					return "", "", 0
				}
			})
			ensured, _, err := ensureQueuedJobsOnRemote(context.Background(), database, "host-alpha", time.Second, time.Second, slog.Default())
			if submitted != 0 {
				t.Fatalf("sbatch received %q after source sync invalidated the declared input", submittedBytes)
			}
			if err != nil || ensured != 0 {
				t.Fatalf("staging owned by a peer must defer submission: ensured=%d err=%v", ensured, err)
			}
			job, err = db.GetJobByID(database, jobID)
			if err != nil || job.LastSyncedStatus != "" {
				t.Fatalf("deferred job was marked dispatched: %+v, %v", job, err)
			}
			var failed int
			if err := database.QueryRow(`SELECT COUNT(*) FROM lifecycle_events WHERE job_id = ? AND event_kind = ?`,
				jobID, db.EventQueueDispatchFailed).Scan(&failed); err != nil {
				t.Fatal(err)
			}
			if failed != 0 {
				t.Fatalf("peer staging created %d dispatch failures instead of deferring", failed)
			}
		})
	}
}

func TestCanonicalNeedReadinessIsScopedToDestination(t *testing.T) {
	for _, readyFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("ready_first_%v", readyFirst), func(t *testing.T) {
			database := db.SetupTestDB(t)
			home := t.TempDir()
			t.Setenv("HOME", home)
			content := []byte("artifact")
			if err := db.UpsertNamedAsset(database, db.NamedAsset{
				Name: "shared-canonical-input", ContentHash: fmt.Sprintf("%x", sha256.Sum256(content)),
				SizeBytes: int64(len(content)), TargetPath: "input/probe.bin",
			}); err != nil {
				t.Fatal(err)
			}
			jobs := make([]*db.Job, 0, 2)
			for _, name := range []string{"missing", "ready"} {
				root := filepath.Join(home, name)
				id, err := db.RecordQueued(database, "host-alpha", root, "cat input/probe.bin", name)
				if err != nil {
					t.Fatal(err)
				}
				if err := db.SetJobNeeds(database, id, []string{"asset:shared-canonical-input"}); err != nil {
					t.Fatal(err)
				}
				job, err := db.GetJobByID(database, id)
				if err != nil {
					t.Fatal(err)
				}
				jobs = append(jobs, job)
			}
			readyPath := filepath.Join(home, "ready", "input", "probe.bin")
			if err := os.MkdirAll(filepath.Dir(readyPath), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(readyPath, content, 0o600); err != nil {
				t.Fatal(err)
			}
			pending, err := collectPendingNeeds(database, jobs[0], false)
			if err != nil || len(pending) != 1 {
				t.Fatalf("fixture needs: %+v, %v", pending, err)
			}
			logs := filepath.Join(home, ".cache", "weft", "logs")
			if err := os.MkdirAll(logs, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(logs, pending[0].markerName), []byte("0\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			acquired, err := db.AcquireAutoLease(t.Context(), database, needsStageLeaseScope("host-alpha", pending[0].markerName), "other-stager", needsStageLeaseTTL)
			if err != nil || !acquired {
				t.Fatalf("fixture staging owner: acquired=%v err=%v", acquired, err)
			}
			mockSSHFunc(t, func(_ string, command string) (string, string, int) {
				probe := exec.Command("sh", "-c", command)
				probe.Dir = home
				out, err := probe.CombinedOutput()
				if err != nil {
					return "", string(out), 1
				}
				return string(out), "", 0
			})
			missing, ready := jobs[0], jobs[1]
			if readyFirst {
				jobs[0], jobs[1] = jobs[1], jobs[0]
			}
			blocked := stageArtifactNeedsForHost(database, "host-alpha", db.BackendSlurm, jobs, time.Second,
				func() (*r2.Client, error) { return nil, fmt.Errorf("fixture must not need a remote read") }, nil)
			if !errors.Is(blocked[missing.ID], errArtifactNeedsInFlight) {
				t.Fatalf("missing destination borrowed another working directory's ready state: %v", blocked[missing.ID])
			}
			if err := blocked[ready.ID]; err != nil {
				t.Fatalf("ready destination borrowed another working directory's missing state: %v", err)
			}
		})
	}
}

// A status sync that observes every active job records the gate the target
// reported for a queued attempt and advances the host's status-sync time.
// Repair-mode contact advances only the contact time.
func TestSyncHostRecordsQueueGateAndStatusSyncTime(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "studio"
	gatedID, err := db.RecordQueued(database, host, "/tmp", "echo gated", "gated job")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLastSyncedStatus(database, gatedID, db.StatusQueued); err != nil {
		t.Fatal(err)
	}
	gated, err := db.GetJobByID(database, gatedID)
	if err != nil || gated == nil || gated.LatestRunID == nil {
		t.Fatalf("gated attempt: %+v, %v", gated, err)
	}
	originalLoad, originalStore := loadQueueConfig, newInventoryQueueStore
	t.Cleanup(func() { loadQueueConfig, newInventoryQueueStore = originalLoad, originalStore })
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{host: {QueueTransport: queueTransportR2Pull}}}, nil
	}
	stateKey, err := inventoryqueue.StateKey(host)
	if err != nil {
		t.Fatal(err)
	}
	// A pending entry whose payload names no attempt cannot say which
	// attempt its reason was evaluated for.
	unfencedID, err := db.RecordQueued(database, host, "/tmp", "echo unfenced", "unfenced job")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLastSyncedStatus(database, unfencedID, db.StatusQueued); err != nil {
		t.Fatal(err)
	}
	unfenced, err := db.GetJobByID(database, unfencedID)
	if err != nil || unfenced == nil || unfenced.LatestRunID == nil {
		t.Fatalf("unfenced attempt: %+v, %v", unfenced, err)
	}
	const reason = "cpu gate: 76% + 58% > 80% target"
	state, err := json.Marshal(inventoryqueue.State{
		Version: inventoryqueue.Version, Host: host, UpdatedAt: time.Now(),
		Runner: opsqueue.RunnerState{
			Pending: []int64{gatedID, unfencedID},
			PendingReasons: map[string]string{
				fmt.Sprint(gatedID):    reason,
				fmt.Sprint(unfencedID): "memory gate",
			},
			PendingPayloads: map[string]opsqueue.RunnerPayloadState{
				fmt.Sprint(gatedID):    {Observation: opsqueue.ObservationPresent, RunID: *gated.LatestRunID},
				fmt.Sprint(unfencedID): {Observation: opsqueue.ObservationUnknown, Detail: "payload run_id is missing"},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	store := &fakeInventoryQueueStore{objects: map[string][]byte{stateKey: state}}
	newInventoryQueueStore = func() (inventoryQueueStore, error) { return store, nil }
	mockSSHFunc(t, func(string, string) (string, string, int) {
		t.Fatal("R2 status reconciliation attempted SSH")
		return "", "", 1
	})

	if _, err := SyncHost(database, host, HostSyncOptions{
		Mode: SyncModeStatus, UseBatchSync: true, SkipSamples: true, Timeout: time.Second,
	}, nil); err != nil {
		t.Fatal(err)
	}
	admissions, err := db.LoadQueueAdmissions(database)
	if err != nil {
		t.Fatal(err)
	}
	if got := admissions[gatedID]; got.Reason != reason || got.RunID != *gated.LatestRunID || !got.Known {
		t.Fatalf("recorded gate = %+v, want %q for run %d", got, reason, *gated.LatestRunID)
	}
	if got, ok := admissions[unfencedID]; !ok || got.Known || got.Reason != "" || got.RunID != *unfenced.LatestRunID {
		t.Fatalf("unfenced pending entry recorded %+v (present %v); want an unknown gate for run %d", got, ok, *unfenced.LatestRunID)
	}
	statusTimes, err := db.LoadHostStatusSyncTimes(database)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := statusTimes[host]; !ok {
		t.Fatal("a complete status sync did not record the host's status-sync time")
	}

	// Repair-mode contact (a deferred queue operation on another host) observes
	// no job status: it advances the contact time, not the status time.
	const repairHost = "repair-host"
	movedID, err := db.RecordQueued(database, "elsewhere", "/tmp", "echo moved", "moved job")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AddDeferredOperation(database, repairHost, db.OpRemoveQueued, movedID, ""); err != nil {
		t.Fatal(err)
	}
	earlier := time.Now().Add(-time.Hour).Truncate(time.Second)
	if err := db.RecordHostStatusSync(database, repairHost, earlier); err != nil {
		t.Fatal(err)
	}
	mockSSHFunc(t, func(string, string) (string, string, int) { return "", "", 0 })
	result, err := SyncHost(database, repairHost, HostSyncOptions{
		Mode: SyncModeRepair, UseBatchSync: true, SkipSamples: true, Timeout: time.Second,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !result.HostContacted {
		t.Fatalf("fixture: repair-mode deferred operation did not contact the host: %+v", result)
	}
	contactTimes, err := db.LoadHostSyncTimes(database)
	if err != nil {
		t.Fatal(err)
	}
	if !contactTimes[repairHost].After(earlier) {
		t.Fatalf("fixture: repair-mode contact did not advance the contact time: %v", contactTimes[repairHost])
	}
	statusTimes, err = db.LoadHostStatusSyncTimes(database)
	if err != nil {
		t.Fatal(err)
	}
	if got := statusTimes[repairHost]; !got.Equal(earlier) {
		t.Fatalf("repair-mode contact moved the status-sync time to %v, want %v", got, earlier)
	}
}

// Independent completion records can update jobs when the runner-state probe
// fails; those updates do not observe the other jobs' statuses, so the host's
// status-sync time must not advance.
func TestSyncHostFailedRunnerProbeDoesNotAdvanceStatusSync(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "studio"
	for _, name := range []string{"completed elsewhere", "still queued"} {
		id, err := db.RecordQueued(database, host, "/tmp", "echo", name)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.UpdateLastSyncedStatus(database, id, db.StatusQueued); err != nil {
			t.Fatal(err)
		}
	}
	originalLoad, originalStore, originalSync := loadQueueConfig, newInventoryQueueStore, syncJobStatusFromR2ForBatch
	t.Cleanup(func() {
		loadQueueConfig, newInventoryQueueStore, syncJobStatusFromR2ForBatch = originalLoad, originalStore, originalSync
	})
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{host: {QueueTransport: queueTransportR2Pull}}}, nil
	}
	// No published runner state: the probe fails.
	store := &fakeInventoryQueueStore{objects: map[string][]byte{}}
	newInventoryQueueStore = func() (inventoryQueueStore, error) { return store, nil }
	completions := 0
	syncJobStatusFromR2ForBatch = func(_ *sql.DB, job *db.Job) (SyncResult, error) {
		if job.Description == "completed elsewhere" {
			completions++
			return SyncResult{Updated: true}, nil
		}
		return SyncResult{}, fmt.Errorf("no completion record")
	}
	mockSSHFunc(t, func(string, string) (string, string, int) {
		t.Fatal("R2 status reconciliation attempted SSH")
		return "", "", 1
	})
	if _, err := SyncHost(database, host, HostSyncOptions{
		Mode: SyncModeStatus, UseBatchSync: true, SkipSamples: true, Timeout: time.Second,
	}, nil); err != nil {
		t.Fatal(err)
	}
	if completions == 0 {
		t.Fatal("fixture: the independent completion record was not consulted")
	}
	statusTimes, err := db.LoadHostStatusSyncTimes(database)
	if err != nil {
		t.Fatal(err)
	}
	if at, ok := statusTimes[host]; ok && !at.IsZero() {
		t.Fatalf("a failed runner-state probe advanced the status-sync time to %v", at)
	}
}

// Contact that observes no job status — no active jobs on the host, only a
// deferred queue operation — must not advance the status-sync time.
func TestSyncHostContactWithoutActiveJobsIsNotAStatusSync(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "contact-only-host"
	movedID, err := db.RecordQueued(database, "elsewhere", "/tmp", "echo moved", "moved job")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AddDeferredOperation(database, host, db.OpRemoveQueued, movedID, ""); err != nil {
		t.Fatal(err)
	}
	mockSSHFunc(t, func(string, string) (string, string, int) { return "", "", 0 })
	result, err := SyncHost(database, host, HostSyncOptions{
		Mode: SyncModeStatus, UseBatchSync: true, SkipSamples: true, Timeout: time.Second,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !result.HostContacted {
		t.Fatalf("fixture: the deferred operation did not contact the host: %+v", result)
	}
	statusTimes, err := db.LoadHostStatusSyncTimes(database)
	if err != nil {
		t.Fatal(err)
	}
	if at, ok := statusTimes[host]; ok && !at.IsZero() {
		t.Fatalf("contact with no active jobs advanced the status-sync time to %v", at)
	}
}

// A pending-status reconciliation that did not observe the job's status
// (unknown queue writer, inconclusive runner state) leaves the host's status
// unobserved even though the reconciliation returned a result.
func TestSyncHostInconclusiveReconcileIsNotAStatusSync(t *testing.T) {
	for _, tc := range []struct {
		name   string
		result ReconcileResult
	}{
		{name: "writer unknown", result: ReconcileResult{Action: "none", StatusUnobserved: true, NoRemoteContact: true}},
		{name: "inconclusive runner state", result: ReconcileResult{Action: "none", StatusUnobserved: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			const host = "reconcile-host"
			jobID, err := db.RecordQueued(database, host, "/tmp", "echo", "pending job")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetPendingStatus(database, jobID, db.StatusCanceled); err != nil {
				t.Fatal(err)
			}
			original := syncAndReconcileForHost
			t.Cleanup(func() { syncAndReconcileForHost = original })
			calls := 0
			syncAndReconcileForHost = func(*sql.DB, *db.Job, ReconcileOptions) (*ReconcileResult, error) {
				calls++
				result := tc.result
				return &result, nil
			}
			mockSSHFunc(t, func(string, string) (string, string, int) { return "", "", 0 })
			for _, useBatch := range []bool{true, false} {
				if _, err := SyncHost(database, host, HostSyncOptions{
					Mode: SyncModeStatus, UseBatchSync: useBatch, SkipSamples: true, Timeout: time.Second,
				}, nil); err != nil {
					t.Fatal(err)
				}
			}
			if calls < 2 {
				t.Fatalf("fixture: reconciliation ran %d times, want once per sync", calls)
			}
			statusTimes, err := db.LoadHostStatusSyncTimes(database)
			if err != nil {
				t.Fatal(err)
			}
			if at, ok := statusTimes[host]; ok && !at.IsZero() {
				t.Fatalf("an unobserved reconciliation advanced the status-sync time to %v", at)
			}
		})
	}
}

// A runner state that was read but names the job only as pending leaves the
// writer unknown; the read is still host contact, though not a status sync.
func TestSyncHostReadRunnerStateWithUnknownWriterIsContact(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "studio"
	jobID, err := db.RecordQueued(database, host, "/tmp", "echo", "session job")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetAttemptSessionName(database, jobID, "weft-session"); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLastSyncedStatus(database, jobID, db.StatusQueued); err != nil {
		t.Fatal(err)
	}
	if err := db.SetPendingStatus(database, jobID, db.StatusCanceled); err != nil {
		t.Fatal(err)
	}
	originalLoad, originalStore := loadQueueConfig, newInventoryQueueStore
	t.Cleanup(func() { loadQueueConfig, newInventoryQueueStore = originalLoad, originalStore })
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{host: {QueueTransport: queueTransportR2Pull}}}, nil
	}
	stateKey, err := inventoryqueue.StateKey(host)
	if err != nil {
		t.Fatal(err)
	}
	state, err := json.Marshal(inventoryqueue.State{
		Version: inventoryqueue.Version, Host: host, UpdatedAt: time.Now(),
		Runner: opsqueue.RunnerState{Pending: []int64{jobID}},
	})
	if err != nil {
		t.Fatal(err)
	}
	store := &fakeInventoryQueueStore{objects: map[string][]byte{stateKey: state}}
	newInventoryQueueStore = func() (inventoryQueueStore, error) { return store, nil }
	mockSSHFunc(t, func(string, string) (string, string, int) { return "", "", 0 })

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if evidence, contacted := observeExactQueueWriterContact(job); evidence != exactQueueWriterUnknown || !contacted {
		t.Fatalf("fixture: writer evidence = %v contacted %v; want unknown after a successful read", evidence, contacted)
	}
	result, err := SyncHost(database, host, HostSyncOptions{
		Mode: SyncModeStatus, UseBatchSync: true, SkipSamples: true, Timeout: time.Second,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !result.HostContacted {
		t.Fatalf("a successful runner-state read was not counted as contact: %+v", result)
	}
	statusTimes, err := db.LoadHostStatusSyncTimes(database)
	if err != nil {
		t.Fatal(err)
	}
	if at, ok := statusTimes[host]; ok && !at.IsZero() {
		t.Fatalf("an unknown writer advanced the status-sync time to %v", at)
	}
}

// A runner state whose pending payload names an older attempt did not observe
// the current attempt, so the host's status-sync time does not advance.
func TestSyncHostStalePendingAttemptIsNotAStatusSync(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "studio"
	jobID, err := db.RecordQueued(database, host, "/tmp", "echo", "requeued job")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLastSyncedStatus(database, jobID, db.StatusQueued); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil || job.LatestRunID == nil {
		t.Fatalf("attempt: %+v, %v", job, err)
	}
	originalLoad, originalStore := loadQueueConfig, newInventoryQueueStore
	t.Cleanup(func() { loadQueueConfig, newInventoryQueueStore = originalLoad, originalStore })
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{host: {QueueTransport: queueTransportR2Pull}}}, nil
	}
	stateKey, err := inventoryqueue.StateKey(host)
	if err != nil {
		t.Fatal(err)
	}
	state, err := json.Marshal(inventoryqueue.State{
		Version: inventoryqueue.Version, Host: host, UpdatedAt: time.Now(),
		Runner: opsqueue.RunnerState{
			Pending: []int64{jobID},
			PendingPayloads: map[string]opsqueue.RunnerPayloadState{
				fmt.Sprint(jobID): {Observation: opsqueue.ObservationPresent, RunID: *job.LatestRunID + 1000},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	store := &fakeInventoryQueueStore{objects: map[string][]byte{stateKey: state}}
	newInventoryQueueStore = func() (inventoryQueueStore, error) { return store, nil }
	mockSSHFunc(t, func(string, string) (string, string, int) {
		t.Fatal("R2 status reconciliation attempted SSH")
		return "", "", 1
	})
	if _, err := SyncHost(database, host, HostSyncOptions{
		Mode: SyncModeStatus, UseBatchSync: true, SkipSamples: true, Timeout: time.Second,
	}, nil); err != nil {
		t.Fatal(err)
	}
	statusTimes, err := db.LoadHostStatusSyncTimes(database)
	if err != nil {
		t.Fatal(err)
	}
	if at, ok := statusTimes[host]; ok && !at.IsZero() {
		t.Fatalf("a pending payload for an older attempt advanced the status-sync time to %v", at)
	}
}

// A runner state that reports an older running attempt did not observe the
// current attempt: no status-sync time in host sync, and an unobserved status
// from the single-job sync path.
func TestStaleRunningAttemptIsNotAStatusObservation(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "studio"
	jobID, err := db.RecordQueued(database, host, "/tmp", "echo", "requeued while an old attempt runs")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLastSyncedStatus(database, jobID, db.StatusQueued); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil || job.LatestRunID == nil {
		t.Fatalf("attempt: %+v, %v", job, err)
	}
	originalLoad, originalStore := loadQueueConfig, newInventoryQueueStore
	t.Cleanup(func() { loadQueueConfig, newInventoryQueueStore = originalLoad, originalStore })
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{host: {QueueTransport: queueTransportR2Pull}}}, nil
	}
	stateKey, err := inventoryqueue.StateKey(host)
	if err != nil {
		t.Fatal(err)
	}
	state, err := json.Marshal(inventoryqueue.State{
		Version: inventoryqueue.Version, Host: host, UpdatedAt: time.Now(),
		Runner: opsqueue.RunnerState{
			Running: map[string]opsqueue.RunnerJobState{
				fmt.Sprint(jobID): {RunID: *job.LatestRunID + 1000},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	store := &fakeInventoryQueueStore{objects: map[string][]byte{stateKey: state}}
	newInventoryQueueStore = func() (inventoryQueueStore, error) { return store, nil }
	mockSSHFunc(t, func(string, string) (string, string, int) {
		t.Fatal("R2 status reconciliation attempted SSH")
		return "", "", 1
	})
	if _, err := SyncHost(database, host, HostSyncOptions{
		Mode: SyncModeStatus, UseBatchSync: true, SkipSamples: true, Timeout: time.Second,
	}, nil); err != nil {
		t.Fatal(err)
	}
	statusTimes, err := db.LoadHostStatusSyncTimes(database)
	if err != nil {
		t.Fatal(err)
	}
	if at, ok := statusTimes[host]; ok && !at.IsZero() {
		t.Fatalf("an older running attempt advanced the status-sync time to %v", at)
	}
	result, err := SyncJob(database, job, SyncOptions{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if !result.StatusUnobserved {
		t.Fatalf("single-job sync of an older running attempt = %+v; want the status unobserved", result)
	}
}

func TestSyncHostRecordsStatusFreshnessBeforeBoundedRestartDiscovery(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "host-alpha"
	activeID, err := db.RecordQueued(database, host, "/tmp", "active", "active")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateQueuedToRunning(database, activeID); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLastSyncedStatus(database, activeID, db.StatusRunning); err != nil {
		t.Fatal(err)
	}
	previousActive := syncActiveQueueRunnerJobs
	previousRestart := syncRestartedQueueRunnerJobs
	t.Cleanup(func() { syncActiveQueueRunnerJobs = previousActive; syncRestartedQueueRunnerJobs = previousRestart })
	syncActiveQueueRunnerJobs = func(*sql.DB, string, []*db.Job, time.Duration) (int, bool, error) { return 0, true, nil }
	var candidates int
	syncRestartedQueueRunnerJobs = func(_ *sql.DB, _ string, jobs []*db.Job, _ time.Duration) (int, error) {
		candidates = len(jobs)
		return 0, nil
	}
	for i := 0; i < maxRestartDiscoveryJobsPerPass+2; i++ {
		id, err := db.RecordQueued(database, host, "/tmp", "restart", "restart candidate")
		if err != nil {
			t.Fatal(err)
		}
		if err := db.MarkDeadByID(database, id); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.UpdateLastRestartCheck(database, host, time.Now().Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	var checkedFreshness bool
	cleanupSSH := ssh.SetRunner(func(_ string, command string) (string, string, error) {
		if strings.Contains(command, "find ") {
			checkedFreshness = true
			times, err := db.LoadHostStatusSyncTimes(database)
			if err != nil {
				return "", "", err
			}
			if _, ok := times[host]; !ok {
				t.Error("status freshness was not recorded before restart discovery")
			}
		}
		return "", "find unavailable", errors.New("find failed")
	})
	defer cleanupSSH()
	_, err = SyncHost(database, host, HostSyncOptions{Mode: SyncModeFull, UseBatchSync: true, NoQueueStart: true, SkipSamples: true, Timeout: time.Second}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !checkedFreshness {
		t.Fatal("restart discovery did not query recent jobs")
	}
	if candidates != maxRestartDiscoveryJobsPerPass {
		t.Fatalf("restart candidates processed = %d, want bound %d", candidates, maxRestartDiscoveryJobsPerPass)
	}
}

func TestSyncHostRestartDiscoveryStopsAfterLookupCancellation(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "host-alpha"
	activeID, err := db.RecordQueued(database, host, "/tmp", "active", "active")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateQueuedToRunning(database, activeID); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLastSyncedStatus(database, activeID, db.StatusRunning); err != nil {
		t.Fatal(err)
	}
	id, err := db.RecordQueued(database, host, "/tmp", "restart", "restart candidate")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkDeadByID(database, id); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLastRestartCheck(database, host, time.Now().Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	previousActive := syncActiveQueueRunnerJobs
	syncActiveQueueRunnerJobs = func(*sql.DB, string, []*db.Job, time.Duration) (int, bool, error) { return 0, true, nil }
	defer func() { syncActiveQueueRunnerJobs = previousActive }()
	var lookupCalled bool
	cleanupSSH := ssh.SetRunner(func(_, command string) (string, string, error) {
		if strings.Contains(command, "find ") {
			lookupCalled = true
			cancel()
			return "", "find failed", errors.New("find failed")
		}
		return "", "", nil
	})
	defer cleanupSSH()
	previous := syncRestartedQueueRunnerJobs
	called := false
	syncRestartedQueueRunnerJobs = func(*sql.DB, string, []*db.Job, time.Duration) (int, error) { called = true; return 0, nil }
	defer func() { syncRestartedQueueRunnerJobs = previous }()
	_, err = SyncHost(database, host, HostSyncOptions{Context: ctx, Mode: SyncModeFull, UseBatchSync: true, NoQueueStart: true, SkipSamples: true, Timeout: time.Second}, nil)
	if !lookupCalled {
		t.Fatal("restart discovery did not perform recent-job lookup")
	}
	if err == nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("sync after lookup cancellation = %v, want canceled/unknown", err)
	}
	if called {
		t.Fatal("restart batch ran after the host sync was stopped")
	}
}

func TestSyncHostEmptyRecentLookupFiltersAllRestartCandidates(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "host-alpha"
	activeID, err := db.RecordQueued(database, host, "/tmp", "active", "active")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateQueuedToRunning(database, activeID); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLastSyncedStatus(database, activeID, db.StatusRunning); err != nil {
		t.Fatal(err)
	}
	id, err := db.RecordQueued(database, host, "/tmp", "restart", "restart candidate")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkDeadByID(database, id); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLastRestartCheck(database, host, time.Now().Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	previousActive := syncActiveQueueRunnerJobs
	syncActiveQueueRunnerJobs = func(*sql.DB, string, []*db.Job, time.Duration) (int, bool, error) { return 0, true, nil }
	defer func() { syncActiveQueueRunnerJobs = previousActive }()
	var lookedRecent bool
	cleanupSSH := ssh.SetRunner(func(_, command string) (string, string, error) {
		if strings.Contains(command, "find ") {
			lookedRecent = true
		}
		return "", "", nil
	})
	defer cleanupSSH()
	previous := syncRestartedQueueRunnerJobs
	called := false
	syncRestartedQueueRunnerJobs = func(*sql.DB, string, []*db.Job, time.Duration) (int, error) { called = true; return 0, nil }
	defer func() { syncRestartedQueueRunnerJobs = previous }()
	if _, err := SyncHost(database, host, HostSyncOptions{Mode: SyncModeFull, UseBatchSync: true, NoQueueStart: true, SkipSamples: true, Timeout: time.Second}, nil); err != nil {
		t.Fatal(err)
	}
	if !lookedRecent {
		t.Fatal("restart discovery did not query recent jobs")
	}
	if called {
		t.Fatal("successful empty recent-file lookup did not filter restart candidates")
	}
}

func TestSyncHostStatusModeRecordsStatusFreshnessForSSHHost(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "host-alpha"
	jobID, err := db.RecordQueued(database, host, "/tmp", "active", "active")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLastSyncedStatus(database, jobID, db.StatusRunning); err != nil {
		t.Fatal(err)
	}
	before := time.Now().Add(-time.Minute)
	if err := db.RecordHostStatusSync(database, host, before); err != nil {
		t.Fatal(err)
	}
	previous := syncActiveQueueRunnerJobs
	called := false
	syncActiveQueueRunnerJobs = func(*sql.DB, string, []*db.Job, time.Duration) (int, bool, error) { called = true; return 0, true, nil }
	defer func() { syncActiveQueueRunnerJobs = previous }()
	cleanupSSH := ssh.SetRunner(func(string, string) (string, string, error) {
		t.Fatal("status-mode sync should not perform SSH maintenance")
		return "", "", nil
	})
	defer cleanupSSH()
	result, err := SyncHost(database, host, HostSyncOptions{Mode: SyncModeStatus, UseBatchSync: true, SkipSamples: true, Timeout: time.Second}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !called || !result.HostContacted {
		t.Fatalf("status sync did not complete active-job observation: called=%v result=%+v", called, result)
	}
	times, err := db.LoadHostStatusSyncTimes(database)
	if err != nil {
		t.Fatal(err)
	}
	if got := times[host]; !got.After(before) {
		t.Fatalf("status freshness = %v, want after %v", got, before)
	}
}
