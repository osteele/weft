package cloudneeds

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/r2resolve"
)

func TestReplacementConsumerPublicationAdmission(t *testing.T) {
	for _, scenario := range []string{"ready", "member", "pending", "failed", "unknown", "absent", "stale-key", "stale-attempt", "tombstoned"} {
		t.Run(scenario, func(t *testing.T) {
			database := db.SetupTestDB(t)
			create := func() *db.Job {
				t.Helper()
				id, err := db.RecordQueued(database, "host-fictional", "/tmp/project", "produce", "")
				if err != nil {
					t.Fatal(err)
				}
				if _, err := database.Exec(`UPDATE job_attempts SET status = 'completed', exit_code = 0, end_time = 1 WHERE job_id = ?`, id); err != nil {
					t.Fatal(err)
				}
				job, err := db.GetJobByID(database, id)
				if err != nil || job.LatestRunID == nil {
					t.Fatalf("producer: %+v %v", job, err)
				}
				return job
			}
			original := create()
			if _, err := database.Exec(`UPDATE job_attempts SET status = 'canceled', exit_code = 1 WHERE job_id = ?`, original.ID); err != nil {
				t.Fatal(err)
			}
			if err := db.SetRequestedStatus(database, original.ID, db.StatusCanceled); err != nil {
				t.Fatal(err)
			}
			declPath, needPath := "output/model", "output/model"
			if scenario == "member" {
				needPath += "/weights.bin"
			}
			spec := fmt.Sprintf("%s:wj%d", needPath, original.ID)
			consumerID, err := db.RecordQueued(database, "", "/tmp/consumer", "consume", "")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobNeeds(database, consumerID, []string{spec}); err != nil {
				t.Fatal(err)
			}
			publisher := create()
			if err := db.SetJobProduces(database, publisher.ID, []string{fmt.Sprintf("%s:%d", declPath, original.ID)}); err != nil {
				t.Fatal(err)
			}
			runID := *publisher.LatestRunID
			base := r2keys.JobAttemptOutputsPrefix(publisher.ID, runID) + declPath
			key := r2keys.JobAttemptOutputsPrefix(publisher.ID, runID) + needPath
			state := &db.AttemptPublicationState{
				JobID: publisher.ID, AttemptID: runID, Sequence: 1, ObservedAt: 1,
				ExecutionState: db.PublicationExecutionComplete, RequiredArtifactsState: db.PublicationStateReady, DrainState: db.PublicationStateReady,
				Artifacts: []db.AttemptPublicationArtifact{{Name: "model", Path: declPath, State: db.PublicationStateReady, PayloadKey: base}},
			}
			var wantErr error
			switch scenario {
			case "pending":
				state.Artifacts[0].State, wantErr = db.PublicationStatePending, ErrArtifactPublicationPending
			case "failed":
				state.Artifacts[0].State, wantErr = db.PublicationStateFailed, ErrArtifactPublicationFailed
			case "unknown":
				state.Artifacts[0].State, wantErr = db.PublicationStateUnknown, ErrArtifactPublicationUnknown
			case "stale-key":
				state.Artifacts[0].PayloadKey = r2keys.JobAttemptOutputsPrefix(original.ID, *original.LatestRunID) + declPath
				wantErr = ErrArtifactPublicationUnknown
			case "absent", "stale-attempt":
				wantErr = ErrArtifactPublicationUnknown
			}
			if scenario != "absent" {
				if _, err := db.UpsertAttemptPublicationState(database, state); err != nil {
					t.Fatal(err)
				}
			}
			if scenario == "stale-attempt" {
				newRun, err := db.CreateAttempt(database, publisher.ID, "host-another", nil, db.StatusRunning)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := database.Exec(`UPDATE job_attempts SET status = 'completed', exit_code = 0, end_time = 2 WHERE id = ?`, newRun); err != nil {
					t.Fatal(err)
				}
			}
			if scenario == "tombstoned" {
				if _, err := database.Exec(`UPDATE jobs SET tombstoned = 1 WHERE id = ?`, publisher.ID); err != nil {
					t.Fatal(err)
				}
			}
			oldReport, oldExists, oldList := getPublicationReport, r2resolve.ObjectExistsFunc, r2resolve.ListObjectsFunc
			t.Cleanup(func() {
				getPublicationReport, r2resolve.ObjectExistsFunc, r2resolve.ListObjectsFunc = oldReport, oldExists, oldList
			})
			getPublicationReport = func(context.Context, *r2.Client, string) ([]byte, error) { return nil, nil }
			// Stale bytes deliberately remain present. Only readiness can reject them.
			r2resolve.ObjectExistsFunc = func(_ context.Context, _ r2resolve.Store, candidate string) (bool, error) {
				return candidate == key || candidate == state.Artifacts[0].PayloadKey, nil
			}
			r2resolve.ListObjectsFunc = func(context.Context, r2resolve.Lister, string) ([]r2.ObjectInfo, error) { return nil, nil }
			consumer, err := db.GetJobByID(database, consumerID)
			if err != nil {
				t.Fatal(err)
			}
			got, err := ResolveSpecs(context.Background(), database, &r2.Client{}, consumer.Needs)
			if scenario == "tombstoned" {
				if err == nil || len(got) != 0 {
					t.Fatalf("tombstoned publisher admitted: %+v %v", got, err)
				}
			} else if wantErr != nil {
				if !errors.Is(err, wantErr) || len(got) != 0 {
					t.Fatalf("admission = %+v %v; want %v", got, err, wantErr)
				}
			} else if want := []cloud.CloudNeed{{Spec: spec, Path: needPath, R2Key: key}}; err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("admission = %+v %v; want %+v", got, err, want)
			}
			fresh, err := db.GetJobByID(database, consumerID)
			if err != nil || !reflect.DeepEqual(fresh.Needs, []string{spec}) {
				t.Fatalf("consumer spec mutated: %+v %v", fresh, err)
			}
		})
	}
}
