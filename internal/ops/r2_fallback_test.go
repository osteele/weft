package ops

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/telemetryarchive"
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
	if unchanged.ExitCode != nil {
		t.Fatalf("current exit code = %d after stale completion, want unset", *unchanged.ExitCode)
	}
	var attemptStatus, failureReason string
	var exitCodeNull, startTimeNull, endTimeNull bool
	if err := database.QueryRow(
		`SELECT status, exit_code IS NULL, start_time IS NULL, end_time IS NULL, COALESCE(failure_reason, '')
		   FROM job_attempts WHERE id = ? AND job_id = ?`,
		currentRunID, jobID,
	).Scan(&attemptStatus, &exitCodeNull, &startTimeNull, &endTimeNull, &failureReason); err != nil {
		t.Fatal(err)
	}
	if attemptStatus != db.StatusQueued || !exitCodeNull || !startTimeNull || !endTimeNull || failureReason != "" {
		t.Fatalf("current attempt after stale completion = status %q exit-null %t start-null %t end-null %t failure %q, want untouched queued attempt", attemptStatus, exitCodeNull, startTimeNull, endTimeNull, failureReason)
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

type cancelingInventoryGetter struct {
	mapObjectGetter
	cancel              context.CancelFunc
	cancelAt            string
	requestsAfterCancel int
}

func (g *cancelingInventoryGetter) GetObject(ctx context.Context, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		g.requestsAfterCancel++
		return nil, err
	}
	if key == g.cancelAt {
		g.cancel()
		return nil, ctx.Err()
	}
	return g.mapObjectGetter.GetObject(ctx, key)
}

func TestInventoryRawBackfillCannotStarvePublicationReports(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	firstID, firstRun, first := inventoryAttempt(t, database, now)
	secondID, secondRun, second := inventoryAttempt(t, database, now)
	report := []byte(`{"sequence":2,"observed_at_unix":1700000000,"facets":{"execution_state":"complete","required_artifacts_state":"ready","drain_state":"ready"}}`)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	getter := &cancelingInventoryGetter{
		mapObjectGetter: mapObjectGetter{
			r2keys.JobAttemptPublicationReport(firstID, firstRun):   report,
			r2keys.JobAttemptPublicationReport(secondID, secondRun): report,
		},
		cancel:   cancel,
		cancelAt: inventoryResultStreamKey(db.HostTelemetryRawKind, firstID, firstRun),
	}

	syncInventoryPublicationReportsWithClient(ctx, getter, database, []*db.Job{first, second})
	state, err := db.GetAttemptPublicationState(database, secondRun)
	if err != nil {
		t.Fatal(err)
	}
	if state.RequiredArtifactsState != "ready" || state.DrainState != "ready" {
		t.Fatalf("later attempt lost its publication report to historical telemetry: %+v", state)
	}
	if getter.requestsAfterCancel != 0 {
		t.Fatalf("continued remote work after cancellation: %d requests", getter.requestsAfterCancel)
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
	syncInventoryPublicationReportsFunc = func(_ context.Context, database *sql.DB, jobs []*db.Job) int {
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

	if got := syncSettlingInventoryPublications(context.Background(), database, "studio", map[int64]bool{seenID: true}, now); got != 1 {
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
	syncInventoryPublicationReportsFunc = func(_ context.Context, database *sql.DB, jobs []*db.Job) int {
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

	if got := syncSettlingInventoryPublications(context.Background(), database, "studio", nil, now); got != 1 {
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
	active, err := db.ListUniqueActiveHosts(context.Background(), database)
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 0 {
		t.Fatalf("active hosts = %v, want none: every job has finished", active)
	}
	got, err := HostsWithSettlingPublication(context.Background(), database, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != "studio" {
		t.Fatalf("hosts with settling publication = %v, want [studio]", got)
	}
}

func TestHostsWithSettlingPublicationRetainsConfirmedHostsWhenTelemetryFails(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "host-alpha"
	originalLoad := loadQueueConfig
	t.Cleanup(func() { loadQueueConfig = originalLoad })
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{
			host: {QueueTransport: queueTransportR2Pull},
		}}, nil
	}
	now := time.Now()
	jobID, err := db.RecordQueued(database, host, "/tmp", "true", "settling publication")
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
	got, err := HostsWithSettlingPublication(context.Background(), database, now)
	if err != nil || len(got) != 1 || got[0] != host {
		t.Fatalf("healthy publication discovery = %v, %v; want [%s], nil", got, err, host)
	}
	if _, err := database.Exec("DROP TABLE job_timeseries_raw_objects"); err != nil {
		t.Fatal(err)
	}
	got, err = HostsWithSettlingPublication(context.Background(), database, now)
	if err == nil || len(got) != 1 || got[0] != host {
		t.Fatalf("partial publication discovery = %v, %v; want [%s] and a telemetry error", got, err, host)
	}
}

type missingHostObjectGetter struct{ mapObjectGetter }

func (g missingHostObjectGetter) GetObject(ctx context.Context, key string) ([]byte, error) {
	if _, ok := g.mapObjectGetter[key]; !ok {
		return nil, &types.NoSuchKey{}
	}
	return g.mapObjectGetter.GetObject(ctx, key)
}

func TestSettledPublicationStillBackfillsCompleteHostStream(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	now := time.Now()
	jobID, err := db.RecordQueued(database, "studio", "/tmp", "work", "host backfill")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobTags(database, jobID, []string{"benchmark"}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	runID := *job.LatestRunID
	if err := db.RecordCompletionByID(database, jobID, 0, now.Unix()); err != nil {
		t.Fatal(err)
	}
	first := fmt.Appendf(nil, "{\"version\":1,\"attempt_id\":%d,\"ts\":1700000000,\"ts_unix_nano\":1700000000000000000,\"elapsed_s\":1,\"elapsed_clock\":\"monotonic\",\"collection_duration_s\":0.01,\"host\":{},\"cgroup\":{},\"processes\":{},\"observations\":[]}\n", runID)
	full := append(append([]byte(nil), first...), fmt.Appendf(nil, "{\"version\":1,\"attempt_id\":%d,\"ts\":1699999999,\"ts_unix_nano\":1699999999000000000,\"elapsed_s\":2,\"elapsed_clock\":\"monotonic\",\"collection_duration_s\":0.01,\"host\":{},\"cgroup\":{},\"processes\":{},\"observations\":[]}\n", runID)...)
	getter := missingHostObjectGetter{mapObjectGetter{
		r2keys.JobAttemptLiveHostTelemetry(jobID, runID): first,
		r2keys.JobAttemptPublicationReport(jobID, runID): fmt.Appendf(nil, `{"sequence":2,"observed_at_unix":%d,"facets":{"execution_state":"complete","required_artifacts_state":"ready","drain_state":"ready"}}`, now.Unix()),
	}}
	previous := syncInventoryPublicationReportsFunc
	t.Cleanup(func() { syncInventoryPublicationReportsFunc = previous })
	syncInventoryPublicationReportsFunc = func(_ context.Context, database *sql.DB, jobs []*db.Job) int {
		return syncInventoryPublicationReportsWithClient(context.Background(), getter, database, jobs)
	}
	telemetryStore := telemetryarchive.NewMemoryStore()
	useTelemetryStore(t, telemetryStore)
	syncSettlingInventoryPublications(context.Background(), database, "studio", nil, now)
	receipt, err := db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind)
	if err != nil || receipt != nil {
		t.Fatalf("provisional live checkpoint finalized = %+v, %v", receipt, err)
	}
	rows, err := db.GetHostTelemetryByRun(database, runID)
	if err != nil || len(rows) != 1 {
		t.Fatalf("provisional host rows = %v, %v", rows, err)
	}
	key := r2keys.JobAttemptResultsPrefix(jobID, runID) + fmt.Sprintf("%d.host-telemetry.jsonl", jobID)
	getter.mapObjectGetter[key] = full
	completionKey := r2keys.JobAttemptResultsPrefix(jobID, runID) + fmt.Sprintf("%d.completion.json", jobID)
	// A results object without the bundle's completion record for exactly
	// this attempt is not proven complete, so it is not archived.
	for _, record := range []string{"", fmt.Sprintf(`{"run_id":%d,"exit_code":0}`, runID+1), `{"exit_code":0}`} {
		if record == "" {
			delete(getter.mapObjectGetter, completionKey)
		} else {
			getter.mapObjectGetter[completionKey] = []byte(record)
		}
		syncSettlingInventoryPublications(context.Background(), database, "studio", nil, now.Add(time.Minute))
		if receipt, err := db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind); err != nil || receipt != nil {
			t.Fatalf("host stream archived with completion record %q: %+v, %v", record, receipt, err)
		}
		if telemetryStore.Puts != 0 {
			t.Fatalf("unconfirmed host stream was published with completion record %q", record)
		}
	}
	getter.mapObjectGetter[completionKey] = fmt.Appendf(nil, `{"run_id":%d,"exit_code":0}`, runID)
	syncSettlingInventoryPublications(context.Background(), database, "studio", nil, now.Add(time.Minute))
	receipt, err = db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind)
	if err != nil || receipt == nil || !receipt.Durable() {
		t.Fatalf("completed host custody = %+v, %v", receipt, err)
	}
	archived, ok := telemetryStore.Object(receipt.R2Key)
	if !ok || string(archived) != string(full) || receipt.R2Key != r2keys.JobAttemptRawHostTelemetry(jobID, runID) {
		t.Fatalf("full host archive at %s = %q", receipt.R2Key, archived)
	}
	pending, err := listInventoryJobsWithPendingRawTelemetry(context.Background(), database, "studio", now.Add(-time.Hour).Unix())
	if err != nil || len(pending) != 0 {
		t.Fatalf("archived attempt still pending = %v, %v", pending, err)
	}
}

// inventoryAttempt records a finished inventory attempt and returns a
// snapshot naming it.
func inventoryAttempt(t *testing.T, database *sql.DB, now time.Time) (int64, int64, *db.Job) {
	t.Helper()
	jobID, err := db.RecordQueued(database, "studio", "/tmp", "work", "inventory raw telemetry")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("GetJobByID = %+v, %v", job, err)
	}
	if err := db.RecordCompletionByID(database, jobID, 0, now.Unix()); err != nil {
		t.Fatal(err)
	}
	snapshot, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	return jobID, *job.LatestRunID, snapshot
}

const (
	inventoryTimeseries = "{\"ts\":10,\"cpu_pct\":25,\"rss_kb\":100}\n{\"ts\":11,\"cpu_pct\":30,\"rss_kb\":120}\n"
	inventoryRich       = "{\"ts\":10,\"elapsed_s\":1,\"proc_rss_kb\":42,\"gpus\":[{\"gpu_index\":\"1\",\"gpu_mem_used_mib\":32},{\"gpu_index\":\"0\",\"gpu_mem_used_mib\":64}]}\n"
)

// inventoryBundle is an attempt's results bundle as the inventory agent
// publishes it, with its runner completion record.
func inventoryBundle(jobID, runID int64) missingHostObjectGetter {
	prefix := r2keys.JobAttemptResultsPrefix(jobID, runID)
	return missingHostObjectGetter{mapObjectGetter{
		prefix + fmt.Sprintf("%d.timeseries.jsonl", jobID): []byte(inventoryTimeseries),
		prefix + fmt.Sprintf("%d.telemetry.jsonl", jobID):  []byte(inventoryRich),
		prefix + fmt.Sprintf("%d.host-telemetry.jsonl", jobID): fmt.Appendf(nil,
			"{\"version\":1,\"attempt_id\":%d,\"ts\":10,\"ts_unix_nano\":10000000000,\"elapsed_s\":1,\"elapsed_clock\":\"monotonic\",\"collection_duration_s\":0.01,\"host\":{},\"cgroup\":{},\"processes\":{},\"observations\":[]}\n", runID),
		prefix + fmt.Sprintf("%d.completion.json", jobID): fmt.Appendf(nil, `{"run_id":%d,"exit_code":0}`, runID),
	}}
}

func TestInventoryArchivesTimeseriesAndRichStreamsFromExactAttemptBundle(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	jobID, runID, job := inventoryAttempt(t, database, time.Now())
	store := telemetryarchive.NewMemoryStore()
	useTelemetryStore(t, store)

	if err := syncInventoryRawTelemetryWithClient(context.Background(), inventoryBundle(jobID, runID), database, job); err != nil {
		t.Fatalf("sync inventory raw telemetry: %v", err)
	}
	for kind, want := range map[string]string{db.TimeseriesRawKind: inventoryTimeseries, db.TelemetryRawKind: inventoryRich} {
		receipt, err := db.GetRawTelemetryObject(database, runID, kind)
		if err != nil || receipt == nil || !receipt.Durable() {
			t.Fatalf("%s custody = %+v, %v", kind, receipt, err)
		}
		if archived, ok := store.Object(receipt.R2Key); !ok || string(archived) != want {
			t.Fatalf("%s archive at %s = %q", kind, receipt.R2Key, archived)
		}
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("timeseries rows after custody = %v, %v", rows, err)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("rich rows after custody = %v, %v", rows, err)
	}
	if summary, err := db.GetTimeseriesSummaryByRun(database, runID); err != nil || summary == nil || summary.SampleCount != 2 || summary.PeakRSSKB != 120 {
		t.Fatalf("retained timeseries summary = %+v, %v", summary, err)
	}
	rollup, err := db.GetRichTelemetryRollup(database, runID)
	if err != nil || rollup == nil || rollup.SampleCount != 1 || rollup.Summary == nil || len(rollup.Summary.GPUs) != 2 {
		t.Fatalf("retained rich rollup = %+v, %v", rollup, err)
	}
}

// Logical terminal status, another attempt's record, or a record without an
// exit code is not proof that the bundle's streams are complete; nothing of
// unknown provenance is imported or published.
func TestInventoryStreamsWithoutExactAttemptCompletionAreRetained(t *testing.T) {
	for name, record := range map[string]func(runID int64) []byte{
		"no completion record (canceled, still running)": nil,
		"record for another attempt":                     func(runID int64) []byte { return fmt.Appendf(nil, `{"run_id":%d,"exit_code":0}`, runID+1) },
		"record without exit code":                       func(runID int64) []byte { return fmt.Appendf(nil, `{"run_id":%d}`, runID) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("XDG_DATA_HOME", t.TempDir())
			database := db.SetupTestDB(t)
			jobID, runID, job := inventoryAttempt(t, database, time.Now())
			bundle := inventoryBundle(jobID, runID)
			completionKey := r2keys.JobAttemptResultsPrefix(jobID, runID) + fmt.Sprintf("%d.completion.json", jobID)
			if record == nil {
				delete(bundle.mapObjectGetter, completionKey)
			} else {
				bundle.mapObjectGetter[completionKey] = record(runID)
			}
			store := telemetryarchive.NewMemoryStore()
			useTelemetryStore(t, store)

			err := syncInventoryRawTelemetryWithClient(context.Background(), bundle, database, job)
			if !errors.Is(err, ErrTelemetrySourceUnconfirmed) {
				t.Fatalf("sync = %v, want unconfirmed source", err)
			}
			if store.Puts != 0 {
				t.Fatalf("%d unconfirmed streams were published", store.Puts)
			}
			for _, kind := range []string{db.TimeseriesRawKind, db.TelemetryRawKind} {
				if receipt, err := db.GetRawTelemetryObject(database, runID, kind); err != nil || receipt != nil {
					t.Fatalf("%s receipt from unconfirmed bundle = %+v, %v", kind, receipt, err)
				}
			}
			if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 0 {
				t.Fatalf("unconfirmed timeseries imported = %v, %v", rows, err)
			}
		})
	}
}

// A pass bound to an attempt does nothing once the job has moved to a newer
// attempt: the bundle at the old attempt's prefix is never attributed to the
// new one, and the new one's streams are not guessed from the old snapshot.
func TestInventoryRawTelemetryBindsToTheObservedAttempt(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	jobID, runID, staleSnapshot := inventoryAttempt(t, database, time.Now())
	newRun, err := db.CreateAttempt(database, jobID, "studio", nil, db.StatusCompleted)
	if err != nil {
		t.Fatal(err)
	}
	telemetrySelectorCloseAttempt(t, database, newRun, db.StatusCompleted, time.Now().Unix())
	store := telemetryarchive.NewMemoryStore()
	useTelemetryStore(t, store)

	if err := syncInventoryRawTelemetryWithClient(context.Background(), inventoryBundle(jobID, runID), database, staleSnapshot); err != nil {
		t.Fatalf("stale snapshot sync = %v", err)
	}
	if store.Puts != 0 {
		t.Fatal("a stale snapshot published telemetry")
	}
	for _, attempt := range []int64{runID, newRun} {
		if rows, err := db.GetTimeseriesByRun(database, attempt); err != nil || len(rows) != 0 {
			t.Fatalf("attempt %d rows from a stale snapshot = %v, %v", attempt, rows, err)
		}
	}
}

// One stream's publication failure neither blocks nor is hidden by a healthy
// stream. The failed stream keeps its rows, stays selected for settlement,
// and finishes custody on a later pass; an unknown put outcome is likewise
// retained until a verified receipt exists.
func TestInventoryStreamFailuresAreIndependentAndRetained(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	now := time.Now()
	jobID, runID, job := inventoryAttempt(t, database, now)
	store := telemetryarchive.NewMemoryStore()
	conflicting := []byte("{\"ts\":99,\"cpu_pct\":1}\n")
	store.Seed(r2keys.JobAttemptRawTimeseries(jobID, runID), conflicting, "")
	useTelemetryStore(t, store)
	bundle := inventoryBundle(jobID, runID)

	err := syncInventoryRawTelemetryWithClient(context.Background(), bundle, database, job)
	if !errors.Is(err, telemetryarchive.ErrRemoteConflict) {
		t.Fatalf("sync with a conflicting timeseries object = %v", err)
	}
	if receipt, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind); err != nil || receipt == nil || !receipt.Durable() {
		t.Fatalf("healthy rich stream was suppressed: %+v, %v", receipt, err)
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 2 {
		t.Fatalf("failed timeseries stream lost its rows: %v, %v", rows, err)
	}
	if receipt, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind); err != nil || receipt != nil {
		t.Fatalf("conflicting timeseries stream acquired custody: %+v, %v", receipt, err)
	}
	if remote, _ := store.Object(r2keys.JobAttemptRawTimeseries(jobID, runID)); string(remote) != string(conflicting) {
		t.Fatalf("existing immutable object was replaced: %q", remote)
	}
	pending, err := listInventoryJobsWithPendingRawTelemetry(context.Background(), database, "studio", now.Add(-time.Hour).Unix())
	if err != nil || len(pending) != 1 || pending[0].ID != jobID {
		t.Fatalf("attempt with retained timeseries rows not selected for settlement: %v, %v", pending, err)
	}

	// The conflict is resolved out of band, but the next put's outcome is
	// unknown: rows stay and no receipt is inferred.
	retry := telemetryarchive.NewMemoryStore()
	retry.PutErrAfterStore = telemetryarchive.ErrSimulatedTransport
	useTelemetryStore(t, retry)
	if err := syncInventoryRawTelemetryWithClient(context.Background(), bundle, database, job); !errors.Is(err, telemetryarchive.ErrPublicationUnverified) {
		t.Fatalf("unknown put outcome = %v", err)
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 2 {
		t.Fatalf("rows after unknown outcome = %v, %v", rows, err)
	}
	if receipt, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind); err != nil || receipt != nil {
		t.Fatalf("receipt inferred from unknown outcome: %+v, %v", receipt, err)
	}

	retry.PutErrAfterStore = nil
	if err := syncInventoryRawTelemetryWithClient(context.Background(), bundle, database, job); err != nil {
		t.Fatalf("resumed sync: %v", err)
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("rows after resumed custody = %v, %v", rows, err)
	}
	if pending, err := listInventoryJobsWithPendingRawTelemetry(context.Background(), database, "studio", now.Add(-time.Hour).Unix()); err != nil || len(pending) != 0 {
		t.Fatalf("archived attempt still pending = %v, %v", pending, err)
	}
}

func TestSyncJobStatusFromR2PersistsSemanticFailureWithZeroExit(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "studio", "/tmp", "true", "semantic R2 completion")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("GetJobByID = %+v, %v", job, err)
	}
	runID := *job.LatestRunID
	marker, err := db.EncodeJobCompletionMarker(db.CompletionMarker{
		ExitCode:  0,
		RunID:     runID,
		StartTime: 1700000001,
		EndTime:   1700000011,
		WorkerResult: &db.CompletionSemanticOutcome{
			SchemaVersion: db.AgentExecutionWorkerResultSchema,
			Status:        db.WorkerResultStatusHarnessFailed,
			Failure:       "harness failed",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	getter := mapObjectGetter{
		r2keys.JobAttemptComplete(jobID, runID): marker,
	}
	result, err := syncJobStatusFromR2WithClient(context.Background(), getter, database, job)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Updated {
		t.Fatal("semantic R2 completion was not recorded")
	}
	completed, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != db.StatusFailed || completed.ExitCode == nil || *completed.ExitCode != 0 {
		t.Fatalf("job = status %q exit %v; want failed with factual exit 0", completed.Status, completed.ExitCode)
	}
}

// telemetrySelectorCloseAttempt stamps an exact terminal status and end time
// on an attempt so fixtures control the window arithmetic precisely.
func telemetrySelectorCloseAttempt(t *testing.T, database *sql.DB, attemptID int64, status string, endedAt int64) {
	t.Helper()
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, end_time = ? WHERE id = ?`,
		status, endedAt, attemptID,
	); err != nil {
		t.Fatalf("close attempt %d as %q at %d: %v", attemptID, status, endedAt, err)
	}
}

// telemetrySelectorRecordTerminal records a finished inventory benchmark job
// on the given host and returns its job and attempt ids.
func telemetrySelectorRecordTerminal(t *testing.T, database *sql.DB, host, description string, endedAt int64) (int64, int64) {
	t.Helper()
	jobID, err := db.RecordQueued(database, host, "/tmp", "true", description)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobTags(database, jobID, []string{"benchmark"}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("GetJobByID = %+v, %v", job, err)
	}
	runID := *job.LatestRunID
	telemetrySelectorCloseAttempt(t, database, runID, db.StatusCompleted, endedAt)
	return jobID, runID
}

// TestListInventoryJobsWithPendingHostTelemetryJudgesAuthoritativeAttemptWindow
// pins the consumer-visible selection boundary of the candidate-driven
// telemetry lookup. Candidacy may come from any raw attempt closed inside the
// window (that is what the idx_job_attempts_recent_end prefilter sees), but
// eligibility is decided only by the canonical job_status projection of the
// latest authoritative attempt: a hidden move-target attempt cannot make a
// job pending, an active-old attempt is not pulled in by the widened
// candidate net, tombstoned and rental-target rows stay out, and the window
// edge is inclusive.
func TestListInventoryJobsWithPendingHostTelemetryJudgesAuthoritativeAttemptWindow(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Unix(1700100000, 0)
	since := now.Add(-24 * time.Hour).Unix()

	recentID, _ := telemetrySelectorRecordTerminal(t, database, "studio", "ended an hour ago", now.Add(-time.Hour).Unix())
	boundaryID, _ := telemetrySelectorRecordTerminal(t, database, "studio", "ended at the window edge", since)
	staleID, _ := telemetrySelectorRecordTerminal(t, database, "studio", "ended one second before the window", since-1)

	// Active-old: an open attempt is a guaranteed candidate, but pending
	// telemetry is scoped to finished attempts, so age must not widen it in.
	activeID, err := db.RecordQueued(database, "studio", "/tmp", "true", "still running after weeks")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobTags(database, activeID, []string{"benchmark"}); err != nil {
		t.Fatal(err)
	}
	if err := db.MarkQueuedJobRunning(database, activeID); err != nil {
		t.Fatal(err)
	}

	tombstonedID, _ := telemetrySelectorRecordTerminal(t, database, "studio", "recent but deleted", now.Add(-time.Hour).Unix())
	if _, err := database.Exec(`UPDATE jobs SET tombstoned = 1 WHERE id = ?`, tombstonedID); err != nil {
		t.Fatal(err)
	}

	// Rental target: the selector only follows inventory-host custody.
	rentalID, _ := func() (int64, int64) {
		launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
		if err != nil {
			t.Fatalf("CreateLaunch: %v", err)
		}
		jobID, err := db.RecordQueued(database, "", "/tmp", "true", "rental work")
		if err != nil {
			t.Fatalf("RecordQueued: %v", err)
		}
		if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
			t.Fatalf("SetJobLaunchID: %v", err)
		}
		if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusCompleted); err != nil {
			t.Fatalf("UpdateLaunchStatus: %v", err)
		}
		job, err := db.GetJobByID(database, jobID)
		if err != nil || job.LatestRunID == nil {
			t.Fatalf("GetJobByID = %+v, %v", job, err)
		}
		telemetrySelectorCloseAttempt(t, database, *job.LatestRunID, db.StatusCompleted, now.Add(-time.Hour).Unix())
		return jobID, *job.LatestRunID
	}()

	// Hidden move-target recency: attempt 1 closed outside the window and the
	// newer attempt closed inside it, but the newer attempt is hidden behind
	// an open move intent, so the authoritative attempt (and the job) stay out.
	recordMoveTargetJob := func(description string, intentState string) int64 {
		t.Helper()
		jobID, err := db.RecordQueued(database, "studio", "/tmp", "true", description)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.SetJobTags(database, jobID, []string{"benchmark"}); err != nil {
			t.Fatal(err)
		}
		job, err := db.GetJobByID(database, jobID)
		if err != nil || job.LatestRunID == nil {
			t.Fatalf("GetJobByID = %+v, %v", job, err)
		}
		firstRun := *job.LatestRunID
		telemetrySelectorCloseAttempt(t, database, firstRun, db.StatusCompleted, now.Add(-72*time.Hour).Unix())
		moveRun, err := db.CreateAttempt(database, jobID, "studio", nil, db.StatusCompleted)
		if err != nil {
			t.Fatalf("CreateAttempt: %v", err)
		}
		telemetrySelectorCloseAttempt(t, database, moveRun, db.StatusCompleted, now.Add(-time.Hour).Unix())
		if intentState != "" {
			var intentID int64
			if err := database.QueryRow(
				`INSERT INTO move_intents (job_id, source_attempt_id, target_kind, state, created_at)
				 VALUES (?, ?, 'new', ?, ?) RETURNING id`,
				jobID, firstRun, intentState, now.Unix(),
			).Scan(&intentID); err != nil {
				t.Fatalf("insert move intent: %v", err)
			}
			if _, err := database.Exec(
				`UPDATE job_attempts SET move_intent_id = ? WHERE id = ?`, intentID, moveRun,
			); err != nil {
				t.Fatal(err)
			}
		}
		return jobID
	}
	hiddenID := recordMoveTargetJob("move target hidden behind an open intent", "open")
	resolvedID := recordMoveTargetJob("move target with an obsoleted intent", "obsoleted")

	pendingIDs := func(host string) []int64 {
		t.Helper()
		jobs, err := listInventoryJobsWithPendingRawTelemetry(context.Background(), database, host, since)
		if err != nil {
			t.Fatalf("listInventoryJobsWithPendingRawTelemetry: %v", err)
		}
		ids := make([]int64, 0, len(jobs))
		for _, job := range jobs {
			ids = append(ids, job.ID)
		}
		return ids
	}

	got := pendingIDs("")
	want := []int64{recentID, boundaryID, resolvedID}
	if len(got) != len(want) {
		t.Fatalf("pending telemetry jobs = %v, want %v (stale %d, active %d, tombstoned %d, rental %d, hidden %d must stay out)",
			got, want, staleID, activeID, tombstonedID, rentalID, hiddenID)
	}
	for _, id := range want {
		if !slices.Contains(got, id) {
			t.Fatalf("pending telemetry jobs = %v, missing expected attempt owner %d", got, id)
		}
	}
	if got := pendingIDs("studio"); len(got) != len(want) {
		t.Fatalf("pending telemetry jobs for studio = %v, want %v", got, want)
	}
	if got := pendingIDs("other-host"); len(got) != 0 {
		t.Fatalf("pending telemetry jobs for an unrelated host = %v, want none", got)
	}
}

// Only complete R2 receipts settle the retry boundary. Local migration
// bodies, unverified pointers, snapshots and current tags cannot prove that
// a historical producer stream is complete.
func TestPendingRawTelemetryRequiresCompleteR2Receipts(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Unix(1700100000, 0)
	since := now.Add(-24 * time.Hour).Unix()
	endedAt := now.Add(-time.Hour).Unix()
	store := telemetryarchive.NewMemoryStore()
	useTelemetryStore(t, store)

	missingID, _ := telemetrySelectorRecordTerminal(t, database, "studio", "no custody evidence", endedAt)
	unprovenID, unprovenRun := telemetrySelectorRecordTerminal(t, database, "studio", "unverified remote pointer", endedAt)
	if _, err := database.Exec(
		`INSERT INTO job_timeseries_raw_objects (job_id, attempt_id, kind, r2_key, confirmed_at, created_at, stored_path)
		 VALUES (?, ?, ?, ?, ?, ?, NULL)`,
		unprovenID, unprovenRun, db.HostTelemetryRawKind, "raw-key", now.Unix(), now.Unix(),
	); err != nil {
		t.Fatal(err)
	}
	localID, localRun := telemetrySelectorRecordTerminal(t, database, "studio", "local migration body", endedAt)
	if _, err := database.Exec(
		`INSERT INTO job_timeseries_raw_objects (job_id, attempt_id, kind, r2_key, size_bytes, confirmed_at, created_at, stored_path)
		 VALUES (?, ?, ?, ?, 10, ?, ?, '/archive/host.jsonl')`,
		localID, localRun, db.HostTelemetryRawKind, "raw-key", now.Unix(), now.Unix(),
	); err != nil {
		t.Fatal(err)
	}
	archivedID, archivedRun := telemetrySelectorRecordTerminal(t, database, "studio", "complete producer custody", endedAt)
	archived, err := db.GetJobByID(database, archivedID)
	if err != nil {
		t.Fatal(err)
	}
	if err := syncInventoryRawTelemetryWithClient(context.Background(), inventoryBundle(archivedID, archivedRun), database, archived); err != nil {
		t.Fatal(err)
	}

	snapshotID, snapshotRun := telemetrySelectorRecordTerminal(t, database, "studio", "host snapshot only", endedAt)
	snapshotJob, err := db.GetJobByID(database, snapshotID)
	if err != nil {
		t.Fatal(err)
	}
	bundle := inventoryBundle(snapshotID, snapshotRun)
	hostKey := inventoryResultStreamKey(db.HostTelemetryRawKind, snapshotID, snapshotRun)
	hostRaw := bundle.mapObjectGetter[hostKey]
	delete(bundle.mapObjectGetter, hostKey)
	if err := syncInventoryRawTelemetryWithClient(context.Background(), bundle, database, snapshotJob); err != nil {
		t.Fatal(err)
	}
	receipt, err := telemetryarchive.PublishSnapshot(context.Background(), store, snapshotID, snapshotRun, db.HostTelemetryRawKind, bytes.NewReader(hostRaw), telemetryarchive.Expectation{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.BindRawTelemetryReceipt(context.Background(), database, db.RawTelemetryObject{
		JobID: snapshotID, AttemptID: snapshotRun, Kind: db.HostTelemetryRawKind,
		R2Key: receipt.Key, SizeBytes: receipt.Size, SHA256: receipt.SHA256, ETag: receipt.ETag, SchemaVersion: 1,
	}); err != nil {
		t.Fatal(err)
	}

	untaggedID, err := db.RecordQueued(database, "studio", "/tmp", "true", "finished without telemetry tags")
	if err != nil {
		t.Fatal(err)
	}
	untagged, err := db.GetJobByID(database, untaggedID)
	if err != nil || untagged.LatestRunID == nil {
		t.Fatalf("GetJobByID = %+v, %v", untagged, err)
	}
	telemetrySelectorCloseAttempt(t, database, *untagged.LatestRunID, db.StatusCompleted, endedAt)

	pending, err := listInventoryJobsWithPendingRawTelemetry(context.Background(), database, "", since)
	if err != nil {
		t.Fatal(err)
	}
	want := map[int64]bool{missingID: true, unprovenID: true, localID: true, snapshotID: true, untaggedID: true}
	for _, job := range pending {
		if !want[job.ID] {
			t.Fatalf("unexpected pending job %d; complete producer %d must stay out", job.ID, archivedID)
		}
		delete(want, job.ID)
	}
	if len(want) != 0 {
		t.Fatalf("unconfirmed stream owners dropped from retry: %v", want)
	}
}

// A started attempt's results bundle can hold its streams before the
// completion record that proves them complete is readable. Nothing is
// imported then, so no rows exist, yet the attempt must stay selected for
// retry after its publication report settles, and must leave the selection
// only once custody is actually established.
func TestUnconfirmedInventoryStreamsWithoutRowsStaySelectedForRetry(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	now := time.Now()
	jobID, err := db.RecordQueued(database, "studio", "/tmp", "work", "started inventory attempt")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordCompletionByID(database, jobID, 0, now.Unix()); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("GetJobByID = %+v, %v", job, err)
	}
	runID := *job.LatestRunID
	bundle := inventoryBundle(jobID, runID)
	completionKey := r2keys.JobAttemptResultsPrefix(jobID, runID) + fmt.Sprintf("%d.completion.json", jobID)
	record := bundle.mapObjectGetter[completionKey]
	delete(bundle.mapObjectGetter, completionKey)
	// The publication report has settled; only raw telemetry is unfinished.
	bundle.mapObjectGetter[r2keys.JobAttemptPublicationReport(jobID, runID)] = fmt.Appendf(nil,
		`{"sequence":2,"observed_at_unix":%d,"facets":{"execution_state":"complete","required_artifacts_state":"ready","drain_state":"ready"}}`, now.Unix())
	store := telemetryarchive.NewMemoryStore()
	useTelemetryStore(t, store)
	previous := syncInventoryPublicationReportsFunc
	t.Cleanup(func() { syncInventoryPublicationReportsFunc = previous })
	syncInventoryPublicationReportsFunc = func(_ context.Context, database *sql.DB, jobs []*db.Job) int {
		return syncInventoryPublicationReportsWithClient(context.Background(), bundle, database, jobs)
	}
	since := now.Add(-time.Hour).Unix()

	syncSettlingInventoryPublications(context.Background(), database, "studio", nil, now)
	if store.Puts != 0 {
		t.Fatal("streams without completion proof were published")
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("unconfirmed rows imported = %v, %v", rows, err)
	}
	pending, err := listInventoryJobsWithPendingRawTelemetry(context.Background(), database, "studio", since)
	if err != nil || len(pending) != 1 || pending[0].ID != jobID {
		t.Fatalf("unconfirmed attempt without rows dropped from retry: %v, %v", pending, err)
	}

	// The completion record becomes readable; the next pass establishes
	// custody and the attempt leaves the selection.
	bundle.mapObjectGetter[completionKey] = record
	syncSettlingInventoryPublications(context.Background(), database, "studio", nil, now.Add(time.Minute))
	for _, kind := range []string{db.TimeseriesRawKind, db.TelemetryRawKind} {
		if obj, err := db.GetRawTelemetryObject(database, runID, kind); err != nil || obj == nil || !obj.Durable() {
			t.Fatalf("%s custody after completion proof = %+v, %v", kind, obj, err)
		}
	}
	if pending, err := listInventoryJobsWithPendingRawTelemetry(context.Background(), database, "studio", since); err != nil || len(pending) != 0 {
		t.Fatalf("archived attempt still pending = %v, %v", pending, err)
	}
}

func TestInventoryTelemetryCancellationDoesNotStrandPool(t *testing.T) {
	inventory.UseTestHosts(t)
	for _, operation := range []struct {
		name string
		run  func(context.Context, *sql.DB, int64) error
	}{
		{"candidate scan", func(ctx context.Context, database *sql.DB, _ int64) error {
			_, err := listInventoryJobsWithPendingRawTelemetry(ctx, database, "host-alpha", time.Now().Add(-time.Hour).Unix())
			return err
		}},
		{"candidate hydration", func(ctx context.Context, database *sql.DB, jobID int64) error {
			_, err := db.GetJobByIDContext(ctx, database, jobID)
			return err
		}},
	} {
		t.Run(operation.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID, err := db.RecordQueued(database, "host-alpha", "/tmp", "echo complete", "pending telemetry")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
				t.Fatal(err)
			}
			if err := db.RecordCompletionByID(database, jobID, 0, time.Now().Unix()); err != nil {
				t.Fatal(err)
			}
			database.SetMaxOpenConns(1)
			held, err := database.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer held.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			priorWaits := database.Stats().WaitCount
			go func() { done <- operation.run(ctx, database, jobID) }()
			waitTick := time.NewTicker(time.Millisecond)
			defer waitTick.Stop()
			waitDeadline := time.NewTimer(time.Second)
			defer waitDeadline.Stop()
			for database.Stats().WaitCount == priorWaits {
				select {
				case err := <-done:
					t.Fatalf("%s returned before waiting for the held connection: %v", operation.name, err)
				case <-waitTick.C:
				case <-waitDeadline.C:
					t.Fatal("database operation did not queue for the held connection")
				}
			}
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("canceled %s returned %v, want context.Canceled", operation.name, err)
				}
			case <-time.After(time.Second):
				held.Close()
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Fatal("database operation remained stranded after releasing the pool")
				}
				t.Fatal("canceled telemetry discovery kept waiting for the foreground connection")
			}
			if err := held.Close(); err != nil {
				t.Fatal(err)
			}
			pending, err := listInventoryJobsWithPendingRawTelemetry(context.Background(), database, "host-alpha", time.Now().Add(-time.Hour).Unix())
			if err != nil || len(pending) != 1 || pending[0].ID != jobID {
				t.Fatalf("after cancellation pending = %v, %v; want original attempt %d still retryable", pending, err, jobID)
			}
		})
	}
}
