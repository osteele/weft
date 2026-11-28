package ops

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventoryqueue"
	"github.com/osteele/weft/internal/opsqueue"
)

type supersessionQueueStore struct {
	*fakeInventoryQueueStore
	afterPut func()
	readErr  error
}

func (s *supersessionQueueStore) GetObject(ctx context.Context, key string) ([]byte, error) {
	if s.readErr != nil {
		return nil, s.readErr
	}
	return s.fakeInventoryQueueStore.GetObject(ctx, key)
}

func (s *supersessionQueueStore) PutObject(ctx context.Context, key string, body io.Reader, contentType string) error {
	if err := s.fakeInventoryQueueStore.PutObject(ctx, key, body, contentType); err != nil {
		return err
	}
	if s.afterPut != nil {
		s.afterPut()
	}
	return nil
}

func TestDeferredQueuedUpdateSettlesOlderGenerationWithoutClearingConcurrentIntent(t *testing.T) {
	database, backing, _ := setupR2QueueNeeds(t)
	store := &supersessionQueueStore{fakeInventoryQueueStore: backing}
	spec, artifactKey, producerRun := recordNeedProducerWithoutPublication(t, database, "")
	roots := []opsqueue.SourceRoot{{MountBasename: "consumer", Hash: strings.Repeat("b", 64), R2Key: "sources/consumer.tar.gz"}}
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
	if err != nil || job == nil || job.LatestRunID == nil {
		t.Fatalf("queued fixture: job=%+v err=%v", job, err)
	}
	stateKey, err := inventoryqueue.StateKey(job.Host)
	if err != nil {
		t.Fatal(err)
	}
	publishReceiver := func(source string, generation int64) {
		t.Helper()
		appliedUpdates := map[string]opsqueue.RunnerUpdateAcknowledgment{}
		if generation > 0 {
			appliedUpdates[fmt.Sprint(generation)] = opsqueue.RunnerUpdateAcknowledgment{JobID: job.ID, RunID: *job.LatestRunID, UpdateID: generation}
		}
		data, err := json.Marshal(inventoryqueue.State{
			Version: inventoryqueue.Version, Host: job.Host, UpdatedAt: time.Now(),
			Runner: opsqueue.RunnerState{UpdatedAt: time.Now().Unix(), AgentVersion: "receiver-fixture", QueueProtocolVersion: 4, QueuedUpdateAcknowledgmentVersion: opsqueue.QueueUpdateAcknowledgmentVersionV1,
				AppliedUpdates: appliedUpdates,
				PendingPayloads: map[string]opsqueue.RunnerPayloadState{fmt.Sprint(job.ID): {
					Observation: opsqueue.ObservationPresent, RunID: *job.LatestRunID, UpdateID: generation,
					SourceManifestSHA256: source, CommandSHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(job.Command))), QueuedUpdateHeld: true,
				}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		backing.objects[stateKey] = data
	}
	publishReceiver(strings.Repeat("c", 64), 0)
	if _, err := RequestQueueUpdate(database, job, ExecuteOptions{Timeout: time.Second}); err == nil {
		t.Fatal("unacknowledged held adoption reported completion")
	}
	pending, err := db.GetDeferredOperations(database, job.Host)
	if err != nil || len(pending) != 1 {
		t.Fatalf("held adoption lost its intent: %+v, %v", pending, err)
	}
	oldID := pending[0].ID
	payload, err := json.Marshal(queuedUpdateAttempt{RunID: *job.LatestRunID})
	if err != nil {
		t.Fatal(err)
	}
	newID, err := db.AddDeferredOperationReturningID(database, job.Host, db.OpUpdateQueuedJob, job.ID, string(payload))
	if err != nil {
		t.Fatal(err)
	}
	publishReceiver(hash, newID)
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, exit_code = 0 WHERE id = ?`, db.StatusCompleted, producerRun); err != nil {
		t.Fatal(err)
	}
	publishNeedProducer(t, database, spec, artifactKey, producerRun)
	newInventoryQueueStore = func() (inventoryQueueStore, error) { return store, nil }
	var concurrentID int64
	store.afterPut = func() {
		store.afterPut = nil
		var err error
		concurrentID, err = db.AddDeferredOperationReturningID(database, job.Host, db.OpUpdateQueuedJob, job.ID, string(payload))
		if err != nil {
			t.Fatal(err)
		}
	}
	result, replayErr := ProcessDeferredQueueOps(database, job.Host, time.Second)
	if !result.HostContacted || concurrentID <= newID || newID <= oldID {
		t.Fatalf("newer publication/concurrent edit did not occur: result=%+v old=%d new=%d concurrent=%d err=%v", result, oldID, newID, concurrentID, replayErr)
	}
	pending, err = db.GetDeferredOperations(database, job.Host)
	if err != nil || len(pending) != 1 || pending[0].ID != concurrentID {
		t.Fatalf("successful newer replay did not settle only covered intents: %+v, %v", pending, err)
	}
	unknown := errors.New("receiver observation unavailable")
	store.readErr = unknown
	if _, err := ProcessDeferredQueueOps(database, job.Host, time.Second); err == nil {
		t.Fatal("unknown receiver observation reported successful replay")
	}
	pending, err = db.GetDeferredOperations(database, job.Host)
	if err != nil || len(pending) != 1 || pending[0].ID != concurrentID {
		t.Fatalf("unknown observation erased current intent: %+v, %v", pending, err)
	}
	store.readErr = nil
	publishReceiver(hash, concurrentID)
	if _, err := ProcessDeferredQueueOps(database, job.Host, time.Second); err != nil {
		t.Fatalf("current acknowledged generation could not recover: %v", err)
	}
	pending, err = db.GetDeferredOperations(database, job.Host)
	if err != nil || len(pending) != 0 {
		t.Fatalf("settled generations survived subsequent replay: %+v, %v", pending, err)
	}
	var ready opsqueue.QueueCommand
	for key, data := range backing.objects {
		if !strings.Contains(key, "/inbox/") {
			continue
		}
		var request inventoryqueue.Request
		if err := json.Unmarshal(data, &request); err != nil {
			t.Fatal(err)
		}
		if request.Command.Job.UpdateID == concurrentID {
			ready = request.Command
		}
	}
	if ready.Op != opsqueue.OpUpdate || ready.Job.QueuedUpdateHeld || ready.Job.RunID != *job.LatestRunID || len(ready.Job.ArtifactNeeds) != 1 || ready.Job.ArtifactNeeds[0].R2Key != artifactKey {
		t.Fatalf("recovered publication lost exact ready/source/needs authority: %+v", ready)
	}
	current, err := db.GetJobByID(database, job.ID)
	if err != nil || current.LatestRunID == nil || *current.LatestRunID != *job.LatestRunID || current.Status != db.StatusQueued || current.Metadata.Source.Pin.Hash != hash {
		t.Fatalf("metadata replay changed physical/source identity: %+v, %v", current, err)
	}
}
