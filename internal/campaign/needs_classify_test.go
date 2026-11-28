package campaign

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloudneeds"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

func TestInventoryProducerNeedsReachRentalManifest(t *testing.T) {
	for _, tc := range []struct {
		state string
		want  error
	}{
		{db.PublicationStateReady, nil},
		{db.PublicationStatePending, cloudneeds.ErrArtifactPublicationPending},
		{db.PublicationStateFailed, cloudneeds.ErrArtifactPublicationFailed},
		{db.PublicationStateUnknown, cloudneeds.ErrArtifactPublicationUnknown},
	} {
		t.Run(tc.state, func(t *testing.T) {
			database := db.SetupTestDB(t)
			producerID, err := db.RecordQueued(database, "host-alpha", "/tmp/project", "produce", "producer")
			if err != nil {
				t.Fatal(err)
			}
			exitCode := 0
			if err := db.CloseAttempt(database, producerID, db.StatusCompleted, &exitCode, time.Now().Unix()); err != nil {
				t.Fatal(err)
			}
			client, key, payload := publishedNeedsClient(t, database, producerID, tc.state)
			consumerID, err := db.RecordQueued(database, "", "/tmp/project", "consume", "rental consumer")
			if err != nil {
				t.Fatal(err)
			}
			spec := fmt.Sprintf("out/x.pkl:%d", producerID)
			if err := db.SetJobNeeds(database, consumerID, []string{spec}); err != nil {
				t.Fatal(err)
			}
			consumer, err := db.GetJobByID(database, consumerID)
			if err != nil {
				t.Fatal(err)
			}
			consumer.Tags = []string{db.TagRental}
			needs, err := resolveCloudNeedsForJob(context.Background(), database, client, consumer)
			if tc.want != nil {
				if !errors.Is(err, tc.want) || len(needs) != 0 {
					t.Fatalf("manifest = %+v, %v; want %v without inputs", needs, err, tc.want)
				}
				return
			}
			if err != nil || len(needs) != 1 {
				t.Fatalf("manifest = %+v, %v; want one staged inventory artifact", needs, err)
			}
			need := needs[0]
			if need.Spec != spec || need.Path != "out/x.pkl" || need.R2Key != key {
				t.Fatalf("staged need = %+v; want %q backed by %q", need, spec, key)
			}
			body, err := client.GetObject(context.Background(), need.R2Key)
			if err != nil || string(body) != payload {
				t.Fatalf("staged artifact bytes = %q, %v; want %q", body, err, payload)
			}
		})
	}
}

func publishedNeedsClient(t *testing.T, database *sql.DB, producerID int64, state string) (*r2.Client, string, string) {
	t.Helper()
	producer, err := db.GetJobByID(database, producerID)
	if err != nil || producer == nil || producer.LatestRunID == nil {
		t.Fatalf("producer attempt = %+v, %v", producer, err)
	}
	runID := *producer.LatestRunID
	key := r2keys.JobAttemptOutputsPrefix(producerID, runID) + "out/x.pkl"
	if state != db.PublicationStateUnknown {
		_, err := db.UpsertAttemptPublicationState(database, &db.AttemptPublicationState{
			AttemptID: runID, JobID: producerID, Sequence: 1, ObservedAt: time.Now().Unix(),
			ExecutionState: db.PublicationExecutionComplete, RequiredArtifactsState: state, DrainState: state,
			Artifacts: []db.AttemptPublicationArtifact{{Name: "model", Path: "out/x.pkl", State: state, PayloadKey: key}},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	const payload = "published inventory model bytes\n"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if strings.TrimPrefix(request.URL.Path, "/fixture/") == key {
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			if request.Method == http.MethodGet {
				_, _ = w.Write([]byte(payload))
			}
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		if state == db.PublicationStateUnknown {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("<Error><Code>AccessDenied</Code></Error>"))
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("<Error><Code>NoSuchKey</Code></Error>"))
	}))
	t.Cleanup(server.Close)
	client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "fixture", AccessKeyID: "test", SecretAccessKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	return client, key, payload
}

// A producer bound to the consumer's own rental is not a backing. While it
// has not completed, admission is pending and no R2 lookup is attempted
// (a nil client would otherwise surface "R2 is not configured").
func TestClassifyNeedsForLaunch_SameRentalUnfinishedProducerIsPending(t *testing.T) {
	for _, launchStatus := range []string{db.LaunchStatusRunning, db.LaunchStatusLaunching} {
		for _, running := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/running=%t", launchStatus, running), func(t *testing.T) {
				database := db.SetupTestDB(t)
				instanceID, err := db.CreateLaunch(database, &db.Launch{Status: launchStatus, Provider: "vastai"})
				if err != nil {
					t.Fatalf("CreateLaunch: %v", err)
				}
				producerID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "echo p", "producer", "")
				if err != nil {
					t.Fatalf("RecordQueuedWithGPU: %v", err)
				}
				if err := db.SetJobLaunchID(database, producerID, instanceID); err != nil {
					t.Fatalf("SetJobLaunchID: %v", err)
				}
				if running {
					if err := db.UpdateQueuedToRunning(database, producerID); err != nil {
						t.Fatalf("UpdateQueuedToRunning: %v", err)
					}
				}
				consumer := &db.Job{ID: 999, Needs: []string{fmt.Sprintf("out/x.pkl:%d", producerID)}}

				cloudNeeds, err := ClassifyNeedsForLaunch(context.Background(), database, nil, consumer)
				if !errors.Is(err, cloudneeds.ErrArtifactPublicationPending) {
					t.Fatalf("ClassifyNeedsForLaunch error = %v, want pending publication", err)
				}
				if confirmedCloudDependencyFailure(err) {
					t.Fatalf("unfinished producer classified as confirmed failure: %v", err)
				}
				if len(cloudNeeds) != 0 {
					t.Fatalf("cloudNeeds = %+v, want none before publication", cloudNeeds)
				}
			})
		}
	}
}

func TestClassifyNeedsForLaunch_CompletedProducerResolvesExactAttempt(t *testing.T) {
	database := db.SetupTestDB(t)
	producerInstanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch producer: %v", err)
	}
	producerID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "echo p", "producer", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, producerID, producerInstanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	consumer := &db.Job{ID: 999, Needs: []string{fmt.Sprintf("out/x.pkl:%d", producerID)}}

	exitCode := 0
	if err := db.CloseAttempt(database, producerID, db.StatusCompleted, &exitCode, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	client, key, _ := publishedNeedsClient(t, database, producerID, db.PublicationStateReady)
	cloudNeeds, err := ClassifyNeedsForLaunch(context.Background(), database, client, consumer)
	if err != nil {
		t.Fatalf("ClassifyNeedsForLaunch: %v", err)
	}
	if len(cloudNeeds) != 1 || cloudNeeds[0].R2Key != key || cloudNeeds[0].Path != "out/x.pkl" {
		t.Fatalf("published input = %+v; want exact attempt source %q", cloudNeeds, key)
	}
}

func TestClassifyNeedsForLaunch_MoveTargetAttemptHiddenBeforeAcceptance(t *testing.T) {
	database := db.SetupTestDB(t)
	sourceLaunchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch source: %v", err)
	}
	targetLaunchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusLaunching, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch target: %v", err)
	}
	producerID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "echo p", "producer", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU producer: %v", err)
	}
	if err := db.SetJobLaunchID(database, producerID, sourceLaunchID); err != nil {
		t.Fatalf("SetJobLaunchID producer source: %v", err)
	}
	client, key, _ := publishedNeedsClient(t, database, producerID, db.PublicationStateReady)
	intent, err := db.CreateMoveIntent(database, db.CreateMoveIntentParams{
		JobID:      producerID,
		TargetKind: db.MoveTargetNew,
	})
	if err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}
	if _, err := db.CreateMoveTargetAttempt(database, intent.ID, producerID, "", &targetLaunchID, db.StatusQueued); err != nil {
		t.Fatalf("CreateMoveTargetAttempt: %v", err)
	}
	consumer := &db.Job{ID: 999, Needs: []string{fmt.Sprintf("out/x.pkl:%d", producerID)}}

	exitCode := 0
	if err := db.CloseAttempt(database, producerID, db.StatusCompleted, &exitCode, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	cloudNeeds, err := ClassifyNeedsForLaunch(context.Background(), database, client, consumer)
	if err != nil {
		t.Fatalf("ClassifyNeedsForLaunch: %v", err)
	}
	if len(cloudNeeds) != 1 || cloudNeeds[0].R2Key != key || cloudNeeds[0].Path != "out/x.pkl" {
		t.Fatalf("move fallback = %+v; want the original published attempt %q", cloudNeeds, key)
	}
}

func TestClassifyNeedsForLaunch_DeadProducerInstanceUsesPublication(t *testing.T) {
	database := db.SetupTestDB(t)
	deadInstance, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusCompleted, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch dead: %v", err)
	}
	producerID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "echo p", "producer", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, producerID, deadInstance); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	consumer := &db.Job{ID: 999, Needs: []string{fmt.Sprintf("out/x.pkl:%d", producerID)}}

	exitCode := 0
	if err := db.CloseAttempt(database, producerID, db.StatusCompleted, &exitCode, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	client, key, _ := publishedNeedsClient(t, database, producerID, db.PublicationStateReady)
	cloudNeeds, err := ClassifyNeedsForLaunch(context.Background(), database, client, consumer)
	if err != nil {
		t.Fatalf("ClassifyNeedsForLaunch: %v", err)
	}
	if len(cloudNeeds) != 1 || cloudNeeds[0].R2Key != key || cloudNeeds[0].Path != "out/x.pkl" {
		t.Fatalf("dead-instance input = %+v; want published source %q", cloudNeeds, key)
	}
}
