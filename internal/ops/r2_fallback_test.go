package ops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
)

type mapObjectGetter map[string][]byte

func (g mapObjectGetter) GetObject(_ context.Context, key string) ([]byte, error) {
	data, ok := g[key]
	if !ok {
		return nil, fmt.Errorf("missing %s", key)
	}
	return data, nil
}

func TestParseCompletionRecordTimes(t *testing.T) {
	tests := []struct {
		name      string
		data      string
		wantRun   int64
		wantStart int64
		wantEnd   int64
	}{
		{
			name:      "all fields present",
			data:      `{"run_id":42,"exit_code":0,"start_time":1700000001,"end_time":1700000011}`,
			wantRun:   42,
			wantStart: 1700000001,
			wantEnd:   1700000011,
		},
		{
			name:    "start_time absent (legacy record)",
			data:    `{"exit_code":0,"end_time":1700000011}`,
			wantEnd: 1700000011,
		},
		{
			name: "malformed json",
			data: `not json`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runID, start, end := parseCompletionRecordTimes([]byte(tt.data))
			if runID != tt.wantRun || start != tt.wantStart || end != tt.wantEnd {
				t.Fatalf("parseCompletionRecordTimes = (%d, %d, %d), want (%d, %d, %d)", runID, start, end, tt.wantRun, tt.wantStart, tt.wantEnd)
			}
		})
	}
}

func TestSyncJobStatusFromR2ScopesCompletionToCurrentAttempt(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "studio", "/tmp", "true", "inventory retry")
	if err != nil {
		t.Fatal(err)
	}
	firstJob, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if firstJob.LatestRunID == nil {
		t.Fatal("first attempt has no run ID")
	}
	firstRunID := *firstJob.LatestRunID
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordCompletionByID(database, jobID, 1, 1700000011); err != nil {
		t.Fatal(err)
	}
	if err := db.RequeueByID(database, jobID); err != nil {
		t.Fatal(err)
	}
	currentJob, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if currentJob.LatestRunID == nil || *currentJob.LatestRunID == firstRunID {
		t.Fatalf("current run ID = %v, want a fresh attempt", currentJob.LatestRunID)
	}
	currentRunID := *currentJob.LatestRunID

	getter := mapObjectGetter{
		r2keys.JobAttemptComplete(jobID, firstRunID): []byte("1"),
		r2keys.JobAttemptResultsPrefix(jobID, firstRunID) + fmt.Sprintf("%d.completion.json", jobID): []byte(
			fmt.Sprintf(`{"run_id":%d,"start_time":1700000001,"end_time":1700000011}`, firstRunID),
		),
	}
	if _, err := syncJobStatusFromR2WithClient(context.Background(), getter, database, firstJob); !errors.Is(err, db.ErrCompletionAttemptNotCurrent) {
		t.Fatalf("stale attempt sync error = %v, want ErrCompletionAttemptNotCurrent", err)
	}
	unchanged, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if unchanged.Status != db.StatusQueued {
		t.Fatalf("current status = %q after stale completion, want queued", unchanged.Status)
	}
	if unchanged.StartTime != 0 {
		t.Fatalf("current start time = %d after stale completion, want unset", unchanged.StartTime)
	}

	getter[r2keys.JobAttemptComplete(jobID, currentRunID)] = []byte("0")
	currentResultKey := r2keys.JobAttemptResultsPrefix(jobID, currentRunID) + fmt.Sprintf("%d.completion.json", jobID)
	getter[currentResultKey] = []byte(
		fmt.Sprintf(`{"run_id":%d,"start_time":1700000020,"end_time":1700000030}`, firstRunID),
	)
	if _, err := syncJobStatusFromR2WithClient(context.Background(), getter, database, currentJob); err == nil {
		t.Fatal("mismatched completion record was accepted")
	}
	getter[currentResultKey] = []byte(
		fmt.Sprintf(`{"run_id":%d,"start_time":1700000020,"end_time":1700000030}`, currentRunID),
	)
	result, err := syncJobStatusFromR2WithClient(context.Background(), getter, database, currentJob)
	if err != nil {
		t.Fatalf("current attempt sync: %v", err)
	}
	if !result.Updated {
		t.Fatal("current attempt sync did not report an update")
	}
	completed, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != db.StatusCompleted || completed.ExitCode == nil || *completed.ExitCode != 0 {
		t.Fatalf("completed job = status %q exit %v", completed.Status, completed.ExitCode)
	}
	if completed.StartTime != 1700000020 {
		t.Fatalf("completed start time = %d, want 1700000020", completed.StartTime)
	}
}

func TestSyncInventoryPublicationReportsIngestsStandaloneReport(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "studio", "/tmp", "true", "inventory publication")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LatestRunID == nil {
		t.Fatal("queued job has no attempt ID")
	}
	runID := *job.LatestRunID
	report := []byte(`{"sequence":2,"observed_at_unix":1700000000,"facets":{"execution_state":"complete","required_artifacts_state":"ready","drain_state":"pending"}}`)
	getter := mapObjectGetter{r2keys.JobAttemptPublicationReport(jobID, runID): report}

	if got := syncInventoryPublicationReportsWithClient(context.Background(), getter, database, []*db.Job{job}); got != 1 {
		t.Fatalf("updated reports = %d, want 1", got)
	}
	state, err := db.GetAttemptPublicationState(database, runID)
	if err != nil {
		t.Fatal(err)
	}
	if state.RequiredArtifactsState != "ready" || state.DrainState != "pending" || state.Sequence != 2 {
		t.Fatalf("publication state = %+v", state)
	}
}

func TestSyncJobStatusFromR2FallsBackToCompletionRecordWhenCompleteMarkerMissing(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "studio", "/tmp", "true", "missing complete marker")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LatestRunID == nil {
		t.Fatal("queued job has no attempt ID")
	}
	runID := *job.LatestRunID

	// Supply ONLY <id>.completion.json; .complete marker is intentionally missing.
	currentResultKey := r2keys.JobAttemptResultsPrefix(jobID, runID) + fmt.Sprintf("%d.completion.json", jobID)
	getter := mapObjectGetter{
		currentResultKey: []byte(
			fmt.Sprintf(`{"run_id":%d,"exit_code":0,"start_time":1700000020,"end_time":1700000030}`, runID),
		),
	}

	result, err := syncJobStatusFromR2WithClient(context.Background(), getter, database, job)
	if err != nil {
		t.Fatalf("syncJobStatusFromR2WithClient failed: %v", err)
	}
	if !result.Updated {
		t.Fatal("syncJobStatusFromR2WithClient did not report an update")
	}
	completed, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != db.StatusCompleted || completed.ExitCode == nil || *completed.ExitCode != 0 {
		t.Fatalf("completed job = status %q exit %v", completed.Status, completed.ExitCode)
	}
	if completed.StartTime != 1700000020 {
		t.Fatalf("completed start time = %d, want 1700000020", completed.StartTime)
	}
	if completed.EndTime == nil || *completed.EndTime != 1700000030 {
		t.Fatalf("completed end time = %v, want 1700000030", completed.EndTime)
	}
}

// TestSyncSettlingInventoryPublicationsRereadsFinishedJobs: a job leaves the
// active sync set when execution completes, often while its result is still
// uploading. Its stored publication state must still be refreshed from the
// attempt report once the agent settles it, or the job reads as pending
// forever although its result was published.
func TestSyncSettlingInventoryPublicationsRereadsFinishedJobs(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Unix(1700100000, 0)
	getter := mapObjectGetter{}
	previous := syncInventoryPublicationReportsFunc
	syncInventoryPublicationReportsFunc = func(database *sql.DB, jobs []*db.Job) int {
		return syncInventoryPublicationReportsWithClient(context.Background(), getter, database, jobs)
	}
	t.Cleanup(func() { syncInventoryPublicationReportsFunc = previous })

	recordFinished := func(description string, observedAt int64) (int64, int64) {
		t.Helper()
		jobID, err := db.RecordQueued(database, "studio", "/tmp", "true", description)
		if err != nil {
			t.Fatal(err)
		}
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			t.Fatal(err)
		}
		runID := *job.LatestRunID
		pending := fmt.Appendf(nil, `{"sequence":2,"observed_at_unix":%d,"facets":{"execution_state":"complete","required_artifacts_state":"ready","drain_state":"pending"}}`, observedAt)
		if _, err := db.IngestAttemptPublicationReport(database, pending, jobID, runID); err != nil {
			t.Fatal(err)
		}
		if err := db.RecordCompletionByID(database, jobID, 0, observedAt); err != nil {
			t.Fatal(err)
		}
		getter[r2keys.JobAttemptPublicationReport(jobID, runID)] = fmt.Appendf(nil,
			`{"sequence":3,"observed_at_unix":%d,"facets":{"execution_state":"complete","required_artifacts_state":"ready","drain_state":"ready"}}`, observedAt+60)
		return jobID, runID
	}
	_, settlingRun := recordFinished("settling", now.Add(-time.Hour).Unix())
	seenID, seenRun := recordFinished("handled this pass", now.Add(-time.Hour).Unix())
	_, oldRun := recordFinished("outside the window", now.Add(-8*24*time.Hour).Unix())

	if got := syncSettlingInventoryPublications(database, "studio", map[int64]bool{seenID: true}, now); got != 1 {
		t.Fatalf("refreshed reports = %d, want 1", got)
	}
	for _, tc := range []struct {
		name  string
		runID int64
		want  string
	}{
		{"finished job within the window", settlingRun, db.PublicationStateReady},
		{"job already synced this pass", seenRun, db.PublicationStatePending},
		{"job past the window", oldRun, db.PublicationStatePending},
	} {
		state, err := db.GetAttemptPublicationState(database, tc.runID)
		if err != nil {
			t.Fatal(err)
		}
		if state.DrainState != tc.want {
			t.Errorf("%s: drain state = %q, want %q", tc.name, state.DrainState, tc.want)
		}
	}
}

// TestSyncSettlingInventoryPublicationsReadsAMissingFirstReport: when the
// first report upload failed or landed after completion was synced, no row
// was ever stored; the later settled report must still be read, within the
// shorter window for attempts that have never reported.
func TestSyncSettlingInventoryPublicationsReadsAMissingFirstReport(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Unix(1700100000, 0)
	getter := mapObjectGetter{}
	previous := syncInventoryPublicationReportsFunc
	syncInventoryPublicationReportsFunc = func(database *sql.DB, jobs []*db.Job) int {
		return syncInventoryPublicationReportsWithClient(context.Background(), getter, database, jobs)
	}
	t.Cleanup(func() { syncInventoryPublicationReportsFunc = previous })

	recordUnreported := func(description string, endedAt int64) int64 {
		t.Helper()
		jobID, err := db.RecordQueued(database, "studio", "/tmp", "true", description)
		if err != nil {
			t.Fatal(err)
		}
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			t.Fatal(err)
		}
		runID := *job.LatestRunID
		if err := db.RecordCompletionByID(database, jobID, 0, endedAt); err != nil {
			t.Fatal(err)
		}
		getter[r2keys.JobAttemptPublicationReport(jobID, runID)] = fmt.Appendf(nil,
			`{"sequence":3,"observed_at_unix":%d,"facets":{"execution_state":"complete","required_artifacts_state":"ready","drain_state":"ready"}}`, endedAt+60)
		return runID
	}
	recentRun := recordUnreported("ended an hour ago", now.Add(-time.Hour).Unix())
	oldRun := recordUnreported("ended two days ago", now.Add(-48*time.Hour).Unix())

	if got := syncSettlingInventoryPublications(database, "studio", nil, now); got != 1 {
		t.Fatalf("refreshed reports = %d, want 1", got)
	}
	recent, err := db.GetAttemptPublicationState(database, recentRun)
	if err != nil {
		t.Fatal(err)
	}
	if recent.DrainState != db.PublicationStateReady {
		t.Errorf("recently ended attempt drain state = %q, want ready", recent.DrainState)
	}
	old, err := db.GetAttemptPublicationState(database, oldRun)
	if err != nil {
		t.Fatal(err)
	}
	if old.DrainState == db.PublicationStateReady {
		t.Errorf("attempt past the missing-report window was read")
	}
}

// TestHostsWithSettlingPublicationSelectsIdleR2Hosts: a sync pass must visit
// an R2-pull host whose only remaining work is a finished job with unsettled
// publication, and must not select a host on another transport.
func TestHostsWithSettlingPublicationSelectsIdleR2Hosts(t *testing.T) {
	database := db.SetupTestDB(t)
	originalLoad := loadQueueConfig
	t.Cleanup(func() { loadQueueConfig = originalLoad })
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{
			"studio": {QueueTransport: queueTransportR2Pull},
		}}, nil
	}
	now := time.Now()
	for _, host := range []string{"studio", "ssh-host"} {
		jobID, err := db.RecordQueued(database, host, "/tmp", "true", "finished on "+host)
		if err != nil {
			t.Fatal(err)
		}
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			t.Fatal(err)
		}
		pending := fmt.Appendf(nil, `{"sequence":2,"observed_at_unix":%d,"facets":{"execution_state":"complete","required_artifacts_state":"ready","drain_state":"pending"}}`, now.Unix())
		if _, err := db.IngestAttemptPublicationReport(database, pending, jobID, *job.LatestRunID); err != nil {
			t.Fatal(err)
		}
		if err := db.RecordCompletionByID(database, jobID, 0, now.Unix()); err != nil {
			t.Fatal(err)
		}
	}
	active, err := db.ListUniqueActiveHosts(database)
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 0 {
		t.Fatalf("active hosts = %v, want none: every job has finished", active)
	}
	if got := HostsWithSettlingPublication(database, now); len(got) != 1 || got[0] != "studio" {
		t.Fatalf("hosts with settling publication = %v, want [studio]", got)
	}
}
