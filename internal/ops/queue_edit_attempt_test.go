package ops

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventoryqueue"
	"github.com/osteele/weft/internal/opsqueue"
)

func TestCheckQueueEditAttemptState(t *testing.T) {
	runID := int64(59491)
	job := &db.Job{ID: 23571, Host: "marg-agent", LatestRunID: &runID}
	pending := &opsqueue.RunnerState{
		QueueProtocolVersion: opsqueue.QueueProtocolVersion, QueuedUpdateAcknowledgmentVersion: opsqueue.QueueUpdateAcknowledgmentVersionV1,
		Pending:     []int64{job.ID},
		PendingRuns: map[string]int64{"23571": runID},
	}
	tests := []struct {
		name      string
		state     *opsqueue.RunnerState
		wantError string
	}{
		{name: "pending exact attempt", state: pending},
		{name: "preparing exact attempt", state: &opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersion, QueuedUpdateAcknowledgmentVersion: opsqueue.QueueUpdateAcknowledgmentVersionV1, Pending: []int64{job.ID}, PendingRuns: map[string]int64{"23571": runID}, Preparing: map[string]opsqueue.RunnerPreparingState{"23571": {RunID: runID}}}, wantError: "preparing"},
		{name: "running exact attempt", state: &opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersion, QueuedUpdateAcknowledgmentVersion: opsqueue.QueueUpdateAcknowledgmentVersionV1, Pending: []int64{job.ID}, PendingRuns: map[string]int64{"23571": runID}, Running: map[string]opsqueue.RunnerJobState{"23571": {RunID: runID}}}, wantError: "running"},
		{name: "pending different attempt", state: &opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersion, QueuedUpdateAcknowledgmentVersion: opsqueue.QueueUpdateAcknowledgmentVersionV1, Pending: []int64{job.ID}, PendingRuns: map[string]int64{"23571": runID + 1}}, wantError: "not pending"},
		{name: "missing pending identity", state: &opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersion, QueuedUpdateAcknowledgmentVersion: opsqueue.QueueUpdateAcknowledgmentVersionV1, Pending: []int64{job.ID}}, wantError: "could not be confirmed"},
		{name: "unknown state", state: nil, wantError: "could not be confirmed"},
		{name: "old runner", state: &opsqueue.RunnerState{Pending: []int64{job.ID}, PendingRuns: map[string]int64{"23571": runID}}, wantError: "could not be confirmed"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := checkQueueEditAttemptState(job, tc.state)
			if tc.wantError == "" {
				if err != nil {
					t.Fatalf("unexpected refusal: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("error = %v, want substring %q", err, tc.wantError)
			}
		})
	}
}

func TestInterpretQueueUpdateAcknowledgment(t *testing.T) {
	runID := int64(59491)
	job := &db.Job{ID: 23571, Host: "marg-agent", LatestRunID: &runID}
	for _, tc := range []struct {
		name        string
		state       *opsqueue.RunnerState
		wantApplied bool
		wantRefusal string
	}{
		{name: "applied exact update", state: &opsqueue.RunnerState{AppliedUpdates: map[string]opsqueue.RunnerUpdateAcknowledgment{"78": {JobID: job.ID, RunID: runID, UpdateID: 78}}}, wantApplied: true},
		{name: "refused exact update", state: &opsqueue.RunnerState{RefusedUpdates: map[string]opsqueue.RunnerUpdateAcknowledgment{"78": {JobID: job.ID, RunID: runID, UpdateID: 78, Reason: "attempt is preparing"}}}, wantRefusal: "attempt is preparing"},
		{name: "wrong run is pending", state: &opsqueue.RunnerState{AppliedUpdates: map[string]opsqueue.RunnerUpdateAcknowledgment{"78": {JobID: job.ID, RunID: runID + 1, UpdateID: 78}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			applied, refusal := interpretQueueUpdateAcknowledgment(job, 78, tc.state)
			if applied != tc.wantApplied || refusal != tc.wantRefusal {
				t.Fatalf("acknowledgment = (%v, %q), want (%v, %q)", applied, refusal, tc.wantApplied, tc.wantRefusal)
			}
		})
	}
}

func TestRequestQueueUpdateReportsApplicationOnlyAfterExactAcknowledgment(t *testing.T) {
	for _, acknowledged := range []bool{false, true} {
		name := "pending"
		if acknowledged {
			name = "acknowledged"
		}
		t.Run(name, func(t *testing.T) {
			database, store, _ := setupR2QueueNeeds(t)
			jobID, err := db.RecordQueued(database, "host-alpha", "/tmp", "echo updated", "queued edit")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobBackend(database, jobID, db.BackendQueueRunner); err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.LatestRunID == nil {
				t.Fatal("queued job has no attempt")
			}
			// A fresh empty test DB assigns the first outbox id to this edit.
			var applied map[string]opsqueue.RunnerUpdateAcknowledgment
			if acknowledged {
				applied = map[string]opsqueue.RunnerUpdateAcknowledgment{
					"1": {JobID: job.ID, RunID: *job.LatestRunID, UpdateID: 1},
				}
			}
			key, err := inventoryqueue.StateKey(job.Host)
			if err != nil {
				t.Fatal(err)
			}
			state, err := json.Marshal(inventoryqueue.State{
				Version: inventoryqueue.Version, Host: job.Host, UpdatedAt: time.Now(),
				Runner: opsqueue.RunnerState{
					UpdatedAt: time.Now().Unix(), QueueProtocolVersion: opsqueue.QueueProtocolVersion,
					QueuedUpdateAcknowledgmentVersion: opsqueue.QueueUpdateAcknowledgmentVersionV1, AppliedUpdates: applied,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			store.objects[key] = state

			result, err := RequestQueueUpdate(database, job, ExecuteOptions{Timeout: time.Second})
			if err != nil || !result.Success || result.Deferred == acknowledged {
				t.Fatalf("acknowledged=%v: result=%+v err=%v", acknowledged, result, err)
			}
			var published bool
			for key, data := range store.objects {
				if !strings.Contains(key, "/inbox/") {
					continue
				}
				var request inventoryqueue.Request
				if err := json.Unmarshal(data, &request); err != nil {
					t.Fatal(err)
				}
				if request.Command.Op == opsqueue.OpUpdate && request.Command.Job.RunID == *job.LatestRunID {
					published = true
				}
			}
			if !published {
				t.Fatal("queued edit update was not published")
			}
			deferred, err := db.GetDeferredOperations(database, job.Host)
			if err != nil {
				t.Fatal(err)
			}
			if len(deferred) != 0 && acknowledged || len(deferred) != 1 && !acknowledged {
				t.Fatalf("acknowledged=%v: remaining intent=%+v", acknowledged, deferred)
			}
		})
	}
}

func TestDeferredRefusedQueueUpdateSetsNotAppliedBlocker(t *testing.T) {
	database, store, _ := setupR2QueueNeeds(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp", "echo updated", "queued edit")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobBackend(database, jobID, db.BackendQueueRunner); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LatestRunID == nil {
		t.Fatal("queued job has no attempt")
	}
	updateID, err := db.AddDeferredOperationReturningID(database, job.Host, db.OpUpdateQueuedJob, job.ID, fmt.Sprintf(`{"run_id":%d}`, *job.LatestRunID))
	if err != nil {
		t.Fatal(err)
	}
	key, err := inventoryqueue.StateKey(job.Host)
	if err != nil {
		t.Fatal(err)
	}
	state, err := json.Marshal(inventoryqueue.State{
		Version: inventoryqueue.Version, Host: job.Host, UpdatedAt: time.Now(),
		Runner: opsqueue.RunnerState{
			UpdatedAt: time.Now().Unix(), QueueProtocolVersion: opsqueue.QueueProtocolVersion,
			QueuedUpdateAcknowledgmentVersion: opsqueue.QueueUpdateAcknowledgmentVersionV1,
			RefusedUpdates: map[string]opsqueue.RunnerUpdateAcknowledgment{
				fmt.Sprint(updateID): {JobID: job.ID, RunID: *job.LatestRunID, UpdateID: updateID, Reason: "attempt is preparing"},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	store.objects[key] = state

	_, err = ProcessDeferredQueueOps(database, job.Host, time.Second)
	if err == nil || !strings.Contains(err.Error(), "queued edit not applied") {
		t.Fatalf("refused edit was not reported as not applied: %v", err)
	}
	after, err := db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(after.PlacementBlockedJSON, "queued edit not applied") || !strings.Contains(after.PlacementBlockedJSON, "attempt is preparing") {
		t.Fatalf("refused edit blocker = %q", after.PlacementBlockedJSON)
	}
	deferred, err := db.GetDeferredOperations(database, job.Host)
	if err != nil || len(deferred) != 0 {
		t.Fatalf("refused update intent remained: %+v, %v", deferred, err)
	}
}
