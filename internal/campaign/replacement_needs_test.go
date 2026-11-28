package campaign

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/osteele/weft/internal/cloudneeds"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/r2resolve"
)

func TestRentalAdmissionMaterializesVersionReplacement(t *testing.T) {
	for _, ready := range []bool{false, true} {
		t.Run(fmt.Sprintf("ready=%v", ready), func(t *testing.T) {
			database := db.SetupTestDB(t)
			original, err := db.RecordQueued(database, "host-original", "/tmp/p", "produce", "")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE job_attempts SET status = 'canceled', exit_code = 1, end_time = 1 WHERE job_id = ?`, original); err != nil {
				t.Fatal(err)
			}
			if err := db.SetRequestedStatus(database, original, db.StatusCanceled); err != nil {
				t.Fatal(err)
			}
			spec := fmt.Sprintf("output/model.pt:%d", original)
			consumerID, err := db.RecordQueued(database, "", "/tmp/c", "consume", "")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobNeeds(database, consumerID, []string{spec}); err != nil {
				t.Fatal(err)
			}
			publisherID, err := db.RecordQueued(database, "host-replacement", "/tmp/p", "produce", "")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobProduces(database, publisherID, []string{spec}); err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE job_attempts SET status = 'completed', exit_code = 0, end_time = 2 WHERE job_id = ?`, publisherID); err != nil {
				t.Fatal(err)
			}
			publisher, err := db.GetJobByID(database, publisherID)
			if err != nil || publisher.LatestRunID == nil {
				t.Fatalf("publisher: %+v %v", publisher, err)
			}
			runID := *publisher.LatestRunID
			key := r2keys.JobAttemptOutputsPrefix(publisherID, runID) + "output/model.pt"
			readiness := db.PublicationStateFailed
			if ready {
				readiness = db.PublicationStateReady
			}
			if _, err := db.UpsertAttemptPublicationState(database, &db.AttemptPublicationState{
				JobID: publisherID, AttemptID: runID, Sequence: 1, ObservedAt: 2,
				ExecutionState: db.PublicationExecutionComplete, RequiredArtifactsState: readiness, DrainState: readiness,
				Artifacts: []db.AttemptPublicationArtifact{{Name: "model", Path: "output/model.pt", State: readiness, PayloadKey: key}},
			}); err != nil {
				t.Fatal(err)
			}
			oldExists := r2resolve.ObjectExistsFunc
			t.Cleanup(func() { r2resolve.ObjectExistsFunc = oldExists })
			r2resolve.ObjectExistsFunc = func(_ context.Context, _ r2resolve.Store, candidate string) (bool, error) {
				if candidate != key {
					t.Fatalf("probed non-authoritative key %q", candidate)
				}
				return true, nil
			}
			consumer, err := db.GetJobByID(database, consumerID)
			if err != nil {
				t.Fatal(err)
			}
			if err := ValidateJobNeedsReadyForCloud(context.Background(), database, consumer); err != nil {
				t.Fatalf("preflight selected failed original instead of replacement: %v", err)
			}
			// Do not replace resolveCloudNeedsFunc: exercise classification,
			// invariant checking, SQLite publication, and exact-key resolution.
			needs, err := resolveCloudNeedsForJob(context.Background(), database, &r2.Client{}, consumer)
			if !ready {
				if !errors.Is(err, cloudneeds.ErrArtifactPublicationFailed) || len(needs) != 0 {
					t.Fatalf("failed replacement admitted: %+v %v", needs, err)
				}
				return
			}
			if err != nil || len(needs) != 1 || needs[0].Spec != spec || needs[0].R2Key != key || needs[0].Path != "output/model.pt" {
				t.Fatalf("rental admission lost version or publisher: %+v %v", needs, err)
			}
		})
	}
}
