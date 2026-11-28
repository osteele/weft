package ops

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/r2keys"
)

// Exercise the real queue admission and serialized payload, not a resolver
// substitute. Only external queue/SSH/object-store boundaries are isolated.
func TestVersionReplacementConsumerAdmission(t *testing.T) {
	for _, transport := range []string{"r2-pull", "pinned-ssh"} {
		for _, scenario := range []string{"ready", "directory", "member", "member-failed", "member-pending", "failed", "pending", "unknown", "execution-pending", "absent", "canceled", "running", "tombstoned", "stale-key", "stale-attempt", "ambiguous"} {
			t.Run(transport+"/"+scenario, func(t *testing.T) {
				database, store, _ := setupR2QueueNeeds(t)
				originalSpec, originalKey, originalRun := recordNeedProducerWithoutPublication(t, database, "host-beta")
				var originalID int64
				if _, err := fmt.Sscanf(originalSpec, "outputs/result.bin:%d", &originalID); err != nil {
					t.Fatal(err)
				}
				artifactPath := "outputs/result.bin"
				declPath := artifactPath
				if scenario == "directory" || strings.HasPrefix(scenario, "member") {
					declPath = "outputs/bank"
					artifactPath = declPath
					if strings.HasPrefix(scenario, "member") {
						artifactPath += "/nested/weights.bin"
					}
				}
				spec := fmt.Sprintf("%s:%d", artifactPath, originalID)
				if err := db.SetJobProduces(database, originalID, []string{declPath}); err != nil {
					t.Fatal(err)
				}
				publishNeedProducer(t, database, originalSpec, originalKey, originalRun)
				if _, err := database.Exec(`UPDATE job_attempts SET status = 'canceled', exit_code = 1 WHERE id = ?`, originalRun); err != nil {
					t.Fatal(err)
				}
				if err := db.SetRequestedStatus(database, originalID, db.StatusCanceled); err != nil {
					t.Fatal(err)
				}
				original, err := db.GetJobByID(database, originalID)
				if err != nil || original.Status != db.StatusCanceled {
					t.Fatalf("original cancellation fixture: %+v %v", original, err)
				}
				// The consumer exists before either retry. Its persisted spec is
				// never rewritten to a publisher ID or a named asset.
				consumer := recordR2NeedsConsumer(t, database, []string{spec})
				failedID, err := db.RecordQueued(database, "host-gamma", "/tmp/failed-retry", "produce", "")
				if err != nil {
					t.Fatal(err)
				}
				declaration := fmt.Sprintf("%s:%d", declPath, originalID)
				if err := db.SetJobProduces(database, failedID, []string{declaration}); err != nil {
					t.Fatal(err)
				}
				if _, err := database.Exec(`UPDATE job_attempts SET status = 'failed', exit_code = 1, end_time = ? WHERE job_id = ?`, time.Now().Unix(), failedID); err != nil {
					t.Fatal(err)
				}
				replacementSpec, _, runID := recordNeedProducerWithoutPublication(t, database, "host-delta")
				var publisherID int64
				if _, err := fmt.Sscanf(replacementSpec, "outputs/result.bin:%d", &publisherID); err != nil {
					t.Fatal(err)
				}
				if err := db.SetJobProduces(database, publisherID, []string{declaration}); err != nil {
					t.Fatal(err)
				}
				key := r2keys.JobAttemptOutputsPrefix(publisherID, runID) + declPath
				state := &db.AttemptPublicationState{
					JobID: publisherID, AttemptID: runID, Sequence: 1, ObservedAt: time.Now().Unix(),
					ExecutionState:         db.PublicationExecutionComplete,
					RequiredArtifactsState: db.PublicationStateReady, DrainState: db.PublicationStateReady,
					Artifacts: []db.AttemptPublicationArtifact{{Name: "result", Path: declPath, State: db.PublicationStateReady, PayloadKey: key}},
				}
				want := []opsqueue.ArtifactNeed{{Spec: spec, Path: artifactPath, R2Key: key}}
				if scenario == "directory" || strings.HasPrefix(scenario, "member") {
					member := "nested/weights.bin"
					store.objects[key+"/"+member] = []byte("replacement weights")
					want[0].Path, want[0].R2Key = declPath+"/"+member, key+"/"+member
				} else {
					store.objects[key] = []byte("replacement bytes")
				}
				switch scenario {
				case "failed", "pending", "unknown":
					state.Artifacts[0].State = scenario
				case "member-failed", "member-pending":
					state.Artifacts[0].State = strings.TrimPrefix(scenario, "member-")
				case "execution-pending":
					state.ExecutionState = db.PublicationExecutionPending
				case "stale-key":
					state.Artifacts[0].PayloadKey = originalKey
				case "ambiguous":
					state.Artifacts = append(state.Artifacts, db.AttemptPublicationArtifact{Name: "conflict", Path: declPath, State: db.PublicationStateReady, PayloadKey: key + ".other"})
					store.objects[key+".other"] = []byte("conflicting bytes")
				}
				if scenario != "absent" {
					if _, err := db.UpsertAttemptPublicationState(database, state); err != nil {
						t.Fatal(err)
					}
				}
				switch scenario {
				case "canceled":
					if _, err := database.Exec(`UPDATE job_attempts SET status = 'canceled', exit_code = NULL, end_time = ? WHERE id = ?`, time.Now().Unix(), runID); err != nil {
						t.Fatal(err)
					}
				case "running":
					if _, err := database.Exec(`UPDATE job_attempts SET status = ?, exit_code = NULL, end_time = NULL WHERE id = ?`, scenario, runID); err != nil {
						t.Fatal(err)
					}
				case "tombstoned":
					if _, err := database.Exec(`UPDATE jobs SET tombstoned = 1 WHERE id = ?`, publisherID); err != nil {
						t.Fatal(err)
					}
				case "stale-attempt":
					newRun, err := db.CreateAttempt(database, publisherID, "host-epsilon", nil, db.StatusRunning)
					if err != nil {
						t.Fatal(err)
					}
					if _, err := database.Exec(`UPDATE job_attempts SET status = 'completed', exit_code = 0, end_time = ? WHERE id = ?`, time.Now().Unix(), newRun); err != nil {
						t.Fatal(err)
					}
				}
				if scenario == "canceled" {
					if err := db.SetRequestedStatus(database, publisherID, db.StatusCanceled); err != nil {
						t.Fatal(err)
					}
				}
				// A newer declaration for another path must not steal this version.
				unrelatedID, err := db.RecordQueued(database, "host-zeta", "/tmp/unrelated", "produce", "")
				if err != nil {
					t.Fatal(err)
				}
				if err := db.SetJobProduces(database, unrelatedID, []string{fmt.Sprintf("outputs/other:%d", originalID)}); err != nil {
					t.Fatal(err)
				}
				mockQueueSourceSync(t, "")
				var sshPayload *opsqueue.CommandJob
				if transport == "pinned-ssh" {
					loadQueueConfig = func() (*config.Config, error) { return &config.Config{}, nil }
					appendQueueCommandSSH = func(_ string, command opsqueue.QueueCommand, _ opsqueue.AppendCommandOptions) error {
						sshPayload = command.Job
						return nil
					}
					mockSSHFunc(t, func(string, string) (string, string, int) { return sshProducerNeedsRunnerStateJSON + "\n", "", 0 })
				}
				err = applyQueueToRemote(database, consumer, time.Second)
				var sent *opsqueue.CommandJob
				if transport == "pinned-ssh" {
					sent = sshPayload
				} else if adds := r2QueueAdds(t, store); len(adds) > 0 {
					if len(adds) != 1 {
						t.Fatalf("queue adds = %d", len(adds))
					}
					sent = &adds[0]
				}
				ready := scenario == "ready" || scenario == "directory" || scenario == "member"
				if !ready {
					if err == nil || sent != nil {
						t.Fatalf("negative replacement evidence admitted: err=%v payload=%+v", err, sent)
					}
				} else if err != nil || sent == nil || !reflect.DeepEqual(sent.ArtifactNeeds, want) || !reflect.DeepEqual(sent.Needs, []string{spec}) {
					t.Fatalf("replacement admission: err=%v payload=%+v want=%+v", err, sent, want)
				}
				persisted, err := db.GetJobByID(database, consumer.ID)
				if err != nil || !reflect.DeepEqual(persisted.Needs, []string{spec}) {
					t.Fatalf("consumer spec changed: %+v, %v", persisted, err)
				}
				if ready && strings.Contains(want[0].R2Key, fmt.Sprintf("jobs/%d/", originalID)) {
					t.Fatal("fixture did not distinguish original from publisher")
				}
			})
		}
	}
}
