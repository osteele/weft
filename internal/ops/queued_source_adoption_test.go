package ops

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventoryqueue"
	"github.com/osteele/weft/internal/opsqueue"
)

func TestQueuedSourceCorrectionRetainsIntentUntilProducerReadiness(t *testing.T) {
	database, store, _ := setupR2QueueNeeds(t)
	spec, artifactKey, producerRun := recordNeedProducerWithoutPublication(t, database, "")
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, exit_code = 1 WHERE id = ?`, db.StatusFailed, producerRun); err != nil {
		t.Fatal(err)
	}
	roots := []opsqueue.SourceRoot{{MountBasename: "consumer", Hash: strings.Repeat("b", 64), R2Key: "sources/root.tar.gz"}}
	hash, err := dataplane.SourceManifestSHA256(roots)
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := RecordQueuedJob(database, QueueJobParams{
		Host: "host-alpha", WorkingDir: "/tmp/consumer", Command: "cat outputs/result.bin", Needs: []string{spec},
		Metadata: &db.JobMetadata{Source: &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{
			Hash: hash, Roots: []db.JobSourcePinRootMetadata{{MountBasename: roots[0].MountBasename, Hash: roots[0].Hash, R2Key: roots[0].R2Key}},
		}}},
	})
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
	publishReceiver := func(source string, updateID int64, held bool) {
		t.Helper()
		key, err := inventoryqueue.StateKey(job.Host)
		if err != nil {
			t.Fatal(err)
		}
		appliedUpdates := map[string]opsqueue.RunnerUpdateAcknowledgment{}
		if updateID > 0 {
			appliedUpdates[fmt.Sprint(updateID)] = opsqueue.RunnerUpdateAcknowledgment{JobID: job.ID, RunID: *job.LatestRunID, UpdateID: updateID}
		}
		data, err := json.Marshal(inventoryqueue.State{
			Version: inventoryqueue.Version, Host: job.Host, UpdatedAt: time.Now(),
			Runner: opsqueue.RunnerState{
				UpdatedAt: time.Now().Unix(), AgentVersion: "external-receiver-fixture", QueueProtocolVersion: 4, QueuedUpdateAcknowledgmentVersion: opsqueue.QueueUpdateAcknowledgmentVersionV1,
				AppliedUpdates: appliedUpdates,
				PendingPayloads: map[string]opsqueue.RunnerPayloadState{
					fmt.Sprint(job.ID): {Observation: opsqueue.ObservationPresent, RunID: *job.LatestRunID, UpdateID: updateID,
						SourceManifestSHA256: source, CommandSHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(job.Command))), QueuedUpdateHeld: held},
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		store.objects[key] = data
	}
	takeCommand := func() opsqueue.QueueCommand {
		t.Helper()
		var commands []opsqueue.QueueCommand
		for key, data := range store.objects {
			if !strings.Contains(key, "/inbox/") {
				continue
			}
			var request inventoryqueue.Request
			if err := json.Unmarshal(data, &request); err != nil {
				t.Fatal(err)
			}
			commands = append(commands, request.Command)
			delete(store.objects, key)
		}
		if len(commands) != 1 {
			t.Fatalf("expected one queued transition, got %+v", commands)
		}
		return commands[0]
	}
	publishReceiver(strings.Repeat("c", 64), 0, false)
	if _, err := RequestQueueUpdate(database, job, ExecuteOptions{Timeout: time.Second}); err == nil {
		t.Fatal("publication without receiver acknowledgement reported completion")
	}
	adoption := takeCommand()
	if adoption.Op != opsqueue.OpAdoptQueuedUpdate || !adoption.Job.QueuedUpdateHeld || adoption.Job.RunID != *job.LatestRunID {
		t.Fatalf("authoritative failed producer permitted executable publication instead of held metadata: %+v", adoption)
	}
	pending, err := db.GetDeferredOperations(database, job.Host)
	if err != nil || len(pending) != 1 || pending[0].ID != adoption.Job.UpdateID {
		t.Fatalf("metadata publication lost its exact deferred readiness intent: %+v, %v", pending, err)
	}
	publishReceiver(job.Metadata.Source.Pin.Hash, adoption.Job.UpdateID, true)
	if _, err := ProcessDeferredQueueOps(database, job.Host, time.Second); err == nil {
		t.Fatal("failed authoritative producer released the held generation")
	}
	for key := range store.objects {
		if strings.Contains(key, "/inbox/") {
			t.Fatalf("failed producer published an executable update: %s", key)
		}
	}
	pending, err = db.GetDeferredOperations(database, job.Host)
	if err != nil || len(pending) != 1 || pending[0].ID != adoption.Job.UpdateID {
		t.Fatalf("failed producer observation lost deferred intent: %+v, %v", pending, err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, exit_code = 0 WHERE id = ?`, db.StatusCompleted, producerRun); err != nil {
		t.Fatal(err)
	}
	publishNeedProducer(t, database, spec, artifactKey, producerRun)
	if _, err := ProcessDeferredQueueOps(database, job.Host, time.Second); err != nil {
		t.Fatalf("ready authoritative publication could not advance the original held intent: %v", err)
	}
	ready := takeCommand()
	if ready.Op != opsqueue.OpUpdate || ready.Job.QueuedUpdateHeld || ready.Job.UpdateID != adoption.Job.UpdateID || len(ready.Job.ArtifactNeeds) != 1 || ready.Job.ArtifactNeeds[0].R2Key != artifactKey {
		t.Fatalf("materialized readiness did not advance the preserved held generation: %+v", ready)
	}
	pending, err = db.GetDeferredOperations(database, job.Host)
	if err != nil || len(pending) != 0 {
		t.Fatalf("ready publication did not settle deferred intent: %+v, %v", pending, err)
	}
	current, err := db.GetJobByID(database, job.ID)
	if err != nil || current.LatestRunID == nil || *current.LatestRunID != *job.LatestRunID || current.Status != db.StatusQueued {
		t.Fatalf("metadata correction changed execution identity/state: %+v, %v", current, err)
	}
}
