package campaign

import (
	"context"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/runner"
)

func TestCloudSourceProvenanceIsAttemptScoped(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "true", "source provenance")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: &db.JobSourceMetadata{
		Hash: "manifest-a",
		Pin:  &db.JobSourcePinMetadata{Hash: "manifest-a", Roots: []db.JobSourcePinRootMetadata{{Hash: "root-a", R2Key: "root.tar.gz"}}},
	}}); err != nil {
		t.Fatal(err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusLaunching})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatal(err)
	}
	job, _ := db.GetJobByID(database, jobID)
	if err := persistCloudSourceDispatch(database, job, "agent-a"); err != nil {
		t.Fatal(err)
	}
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil || len(attempts) != 1 {
		t.Fatalf("attempts = %+v, err = %v", attempts, err)
	}
	creditManifestCompletions(database, launchID, &runner.InstanceCompletionManifest{
		CompletedAtUnix: 123,
		Jobs:            []runner.JobCompletionSummary{{JobID: jobID, ExitCode: 0, UploadStatus: "ok"}},
	})
	attempts, _ = db.ListAttempts(database, jobID)
	execution := attempts[0].Metadata.Source.Execution
	if execution.Verification != db.SourceVerificationPending || execution.VerifiedSHA256 != "" || execution.VerifiedAt != 0 || execution.AgentVersion != "agent-a" {
		t.Fatalf("completion manufactured source evidence: %+v", execution)
	}
}

func TestCloudSourceRestoreFailureIsNotReportedVerified(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "true", "source provenance")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: &db.JobSourceMetadata{
		Pin: &db.JobSourcePinMetadata{Hash: "manifest-a", Roots: []db.JobSourcePinRootMetadata{{Hash: "root-a"}}},
	}}); err != nil {
		t.Fatal(err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusLaunching})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatal(err)
	}
	job, _ := db.GetJobByID(database, jobID)
	if err := persistCloudSourceDispatch(database, job, "agent-a"); err != nil {
		t.Fatal(err)
	}
	attempts, _ := db.ListAttempts(database, jobID)
	if _, err := SyncCloudSourceExecution(context.Background(), nil, database, jobID, attempts[0].ID, db.FailureReasonSourceRestoreFailed, time.Unix(456, 0)); err != nil {
		t.Fatal(err)
	}
	attempts, _ = db.ListAttempts(database, jobID)
	if got := attempts[0].Metadata.Source.Execution.Verification; got != db.SourceVerificationObjectsUnavailable {
		t.Fatalf("verification = %q", got)
	}
}

func TestHedgeDispatchProvenanceAndDependencyPinsRemainOnTheDispatchedAttempt(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "true", "hedged provenance")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: &db.JobSourceMetadata{
		Pin: &db.JobSourcePinMetadata{Hash: "manifest-a", Roots: []db.JobSourcePinRootMetadata{{Hash: "root-a"}}},
	}}); err != nil {
		t.Fatal(err)
	}
	launchIDs := make([]int64, 2)
	for i := range launchIDs {
		launchIDs[i], err = db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusLaunching, Provider: "vastai"})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := db.RegisterHedgeCohort(database, launchIDs[0], launchIDs, 2, time.Now().Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	firstID, err := db.CreateHedgeAttempt(database, jobID, launchIDs[0], launchIDs[0])
	if err != nil {
		t.Fatal(err)
	}
	secondID, err := db.CreateHedgeAttempt(database, jobID, launchIDs[1], launchIDs[0])
	if err != nil {
		t.Fatal(err)
	}
	first, err := db.BuildHedgeAttemptJob(database, jobID, firstID)
	if err != nil {
		t.Fatal(err)
	}
	if err := persistCloudSourceDispatch(database, first, "agent-a"); err != nil {
		t.Fatal(err)
	}
	second, err := db.BuildHedgeAttemptJob(database, jobID, secondID)
	if err != nil {
		t.Fatal(err)
	}
	if second.Metadata.Source.Execution != nil {
		t.Fatalf("undispatched sibling inherited physical dispatch evidence: %+v", second.Metadata)
	}
	winner, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	execution := winner.Metadata.Source.Execution
	if execution == nil || execution.AgentVersion != "agent-a" || execution.Verification != db.SourceVerificationPending || execution.VerifiedSHA256 != "" {
		t.Fatalf("authoritative dispatch provenance missing or overwritten: %+v", execution)
	}
}
