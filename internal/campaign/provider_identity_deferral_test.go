package campaign

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
)

func TestTerminalPreparationDefersUntilProviderIdentityAndClientAvailable(t *testing.T) {
	for _, missing := range []string{"identity", "client"} {
		t.Run(missing, func(t *testing.T) {
			database := db.SetupTestDB(t)
			launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "test-gpu"})
			if err != nil {
				t.Fatal(err)
			}
			jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "true", "identity-deferral", "")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
				t.Fatal(err)
			}
			if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
				t.Fatal(err)
			}
			jobBefore, err := db.GetJobByID(database, jobID)
			if err != nil || jobBefore == nil || jobBefore.LatestRunID == nil {
				t.Fatalf("running fixture=%+v err=%v", jobBefore, err)
			}
			if missing == "client" {
				if err := db.SetLaunchProviderID(database, launchID, "owned-provider-1"); err != nil {
					t.Fatal(err)
				}
			}
			launch, err := db.GetLaunch(database, launchID)
			if err != nil {
				t.Fatal(err)
			}
			var reads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				reads.Add(1)
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusNotFound)
				fmt.Fprint(w, "<Error><Code>NoSuchKey</Code><Message>private fixture absent</Message></Error>")
			}))
			t.Cleanup(server.Close)
			store, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test", AccessKeyID: "private-test-key", SecretAccessKey: "private-test-secret"})
			if err != nil {
				t.Fatal(err)
			}
			// Validate the HTTP instrument before asserting absence of reads.
			if _, err := store.ObjectExists(context.Background(), "positive-control"); err != nil {
				t.Fatal(err)
			}
			if reads.Load() == 0 {
				t.Fatal("object-store positive control did not reach fixture")
			}
			reads.Store(0)
			var destroys atomic.Int32
			readyClient := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, DestroyInstanceFunc: func(id string) error {
				if id != "owned-provider-1" {
					return fmt.Errorf("unexpected resource %q", id)
				}
				destroys.Add(1)
				return nil
			}}
			var client cloud.Client = readyClient
			if missing == "client" {
				client = nil
			}
			action := InstanceAction{Kind: ActionRunningStalled, TerminalStatus: db.LaunchStatusFailed,
				TerminationReason: db.TerminationReasonInfraFailure, DestroyProvider: true,
				ResetJobs: true, AttemptOutcome: db.AttemptOutcomeOrphaned}
			for n := 0; n < 3; n++ {
				if reconciled, terminated := executeReconcileAction(context.Background(), database, client, store, launch, action); reconciled || terminated {
					t.Fatalf("missing %s became terminal: %v,%v", missing, reconciled, terminated)
				}
			}
			if reads.Load() != 0 || destroys.Load() != 0 {
				t.Errorf("unchanged missing %s repeated terminal preparation: object requests=%d destroys=%d", missing, reads.Load(), destroys.Load())
			}
			after, err := db.GetLaunch(database, launchID)
			if err != nil || after.Status != db.LaunchStatusRunning || after.TerminationIntent != nil {
				t.Fatalf("unknown resource changed teardown/billable lifecycle: %+v err=%v", after, err)
			}
			jobAfter, err := db.GetJobByID(database, jobID)
			if err != nil || jobAfter.Status != jobBefore.Status || jobAfter.LatestRunID == nil || *jobAfter.LatestRunID != *jobBefore.LatestRunID {
				t.Fatalf("unknown resource changed physical attempt: %+v err=%v", jobAfter, err)
			}
			if err := db.SetLaunchProviderID(database, launchID, "owned-provider-1"); err != nil {
				t.Fatal(err)
			}
			launch, err = db.GetLaunch(database, launchID)
			if err != nil {
				t.Fatal(err)
			}
			reads.Store(0)
			if reconciled, terminated := executeReconcileAction(context.Background(), database, readyClient, store, launch, action); !reconciled || !terminated {
				t.Fatalf("recorded identity/client did not wake teardown: %v,%v", reconciled, terminated)
			}
			if reads.Load() == 0 || destroys.Load() != 1 {
				t.Fatalf("known-resource wake did not prepare then destroy: reads=%d destroys=%d", reads.Load(), destroys.Load())
			}
			after, err = db.GetLaunch(database, launchID)
			if err != nil || after.Status != db.LaunchStatusFailed || after.TerminationIntent == nil || after.TerminationIntent.DestroySucceededAtUnix == 0 {
				t.Fatalf("acknowledged teardown not committed: %+v err=%v", after, err)
			}
		})
	}
}
