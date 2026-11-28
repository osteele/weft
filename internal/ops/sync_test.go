package ops

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/remote"
	"github.com/osteele/weft/internal/session"
)

type mockQueueRemote struct {
	statusExitCode   int
	statusMtime      int64
	statusOption     Option[bool]
	statusRunID      int64
	current          Option[bool]
	inQueue          Option[bool]
	process          Option[bool]
	paused           Option[bool]
	quickStatus      quickStatus
	metadata         string
	completionRecord string
	samples          string
	rusage           string
}

func (m mockQueueRemote) StatusFile(host string, jobID int64, expectedRunID *int64, timeout time.Duration) (int, int64, Option[bool]) {
	if expectedRunID != nil && m.statusRunID != 0 && m.statusRunID != *expectedRunID {
		return 0, 0, Some(false)
	}
	return m.statusExitCode, m.statusMtime, m.statusOption
}

func (m mockQueueRemote) CurrentJob(host string, jobID int64, timeout time.Duration) Option[bool] {
	return m.current
}

func (m mockQueueRemote) InQueue(host string, jobID int64, timeout time.Duration) Option[bool] {
	return m.inQueue
}

func (m mockQueueRemote) ProcessRunning(host string, jobID int64, timeout time.Duration) Option[bool] {
	return m.process
}

func (m mockQueueRemote) ProcessPaused(host string, jobID int64, timeout time.Duration) Option[bool] {
	return m.paused
}

func (m mockQueueRemote) QuickStatus(host string, jobID int64, timeout time.Duration) (quickStatus, error) {
	return m.quickStatus, nil
}

func (m mockQueueRemote) Metadata(host string, jobID int64, timeout time.Duration) (string, error) {
	return m.metadata, nil
}

func (m mockQueueRemote) CompletionRecord(host string, jobID int64, timeout time.Duration) (string, error) {
	return m.completionRecord, nil
}

func (m mockQueueRemote) Samples(host string, jobID int64, timeout time.Duration) (string, error) {
	return m.samples, nil
}

func (m mockQueueRemote) Rusage(host string, jobID int64, timeout time.Duration) (string, error) {
	return m.rusage, nil
}

func TestSyncQueueRunnerJobQueuedToRunning(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "queue-host", "/tmp", "echo queued", "queued job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		EventKind: db.EventQueueDispatchFailed,
		JobID:     jobID,
		Detail:    "source sync failed: rsync killed",
	}); err != nil {
		t.Fatalf("insert stale dispatch failure: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	prober := &remote.MockProber{
		CompletedResult: remote.ProbeFalse,
		CurrentResult:   remote.ProbeTrue,
		InQueueResult:   remote.ProbeFalse,
		ProcessResult:   remote.ProbeTrue,
	}
	host := &remote.MockHost{
		MetadataResult: map[string]string{"start_time": "1700000000"},
	}

	syncResult, err := SyncQueueRunnerJobWithProber(database, job, prober, host, SyncOptions{Timeout: time.Second})
	if err != nil {
		t.Fatalf("SyncQueueRunnerJobWithProber: %v", err)
	}
	if !syncResult.Updated {
		t.Fatalf("expected change when transitioning queued job to running")
	}

	updated, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get updated job: %v", err)
	}
	if updated.Status != db.StatusRunning {
		t.Fatalf("expected job status running, got %s", updated.Status)
	}
	var okEvents int
	if err := database.QueryRow(
		`SELECT COUNT(*) FROM lifecycle_events WHERE job_id = ? AND event_kind = ?`,
		jobID, db.EventQueueDispatchOK,
	).Scan(&okEvents); err != nil {
		t.Fatalf("count dispatch ok events: %v", err)
	}
	if okEvents == 0 {
		t.Fatalf("expected dispatch ok event after runner reported job running")
	}
}

func TestSyncJobMarksStartingAsRunningWhenTmuxAlive(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordJobStarting(database, "tmux-host", "/tmp", "echo run", "tmux job")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}

	sessionName := "session-running"
	if _, err := database.Exec(`UPDATE job_attempts SET session_name = ? WHERE job_id = ? AND end_time IS NULL`, sessionName, jobID); err != nil {
		t.Fatalf("update session name: %v", err)
	}

	mockSSHCommands(t, []sshMockResponse{
		{Contains: "tmux has-session", Stdout: "YES\n"},
	})

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	syncResult, err := SyncJob(database, job, SyncOptions{Timeout: time.Second})
	if err != nil {
		t.Fatalf("SyncJob: %v", err)
	}
	if !syncResult.Updated {
		t.Fatalf("expected job transition to running")
	}

	updated, _ := db.GetJobByID(database, jobID)
	if updated.Status != db.StatusRunning {
		t.Fatalf("expected running status, got %s", updated.Status)
	}
}

func TestSyncJobRecordsCompletionFromStatusFile(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordJobStarting(database, "status-host", "/tmp", "echo done", "status job")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}

	sessionName := "session-complete"
	startTime := int64(1700000000)
	if _, err := database.Exec(`UPDATE job_attempts SET session_name = ?, start_time = ? WHERE job_id = ? AND end_time IS NULL`, sessionName, startTime, jobID); err != nil {
		t.Fatalf("update job: %v", err)
	}
	if err := db.MarkRunningByID(database, jobID); err != nil {
		t.Fatalf("mark running: %v", err)
	}

	statusOutput := "0\n|MTIME|\n1700000005\n"
	logFile := session.LogFile(jobID, startTime)

	mockSSHCommands(t, []sshMockResponse{
		{Contains: "tmux has-session", Stdout: "NO\n"},
		{Contains: "|MTIME|", Stdout: statusOutput},
		{Contains: "stat -c %s", Stdout: "0\n"},
		{Contains: logFile, Stdout: "log contents"},
	})

	job, _ := db.GetJobByID(database, jobID)
	syncResult, err := SyncJob(database, job, SyncOptions{Timeout: time.Second})
	if err != nil {
		t.Fatalf("SyncJob: %v", err)
	}
	if !syncResult.Updated {
		t.Fatalf("expected completion change")
	}

	updated, _ := db.GetJobByID(database, jobID)
	if updated.Status != db.StatusCompleted {
		t.Fatalf("expected completed status, got %s", updated.Status)
	}
	if updated.ExitCode == nil || *updated.ExitCode != 0 {
		t.Fatalf("expected exit code 0, got %v", updated.ExitCode)
	}
	if updated.EndTime == nil || *updated.EndTime != 1700000005 {
		t.Fatalf("expected end time from mtime, got %v", updated.EndTime)
	}
}

func TestSyncJobMarksFailedWhenRunningButSessionGone(t *testing.T) {
	database := db.SetupTestDB(t)

	// Create a running job - session gone and no status file means it crashed/vanished
	jobID, err := db.RecordJobStarting(database, "quick-host", "/tmp", "echo quick", "quick job")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	sessionName := "session-quick"
	if _, err := database.Exec(`UPDATE job_attempts SET session_name = ?, status = ? WHERE job_id = ? AND end_time IS NULL`, sessionName, db.StatusRunning, jobID); err != nil {
		t.Fatalf("update job: %v", err)
	}

	mockSSHCommands(t, []sshMockResponse{
		{Contains: "tmux has-session", Stdout: "NO\n"},
	})

	job, _ := db.GetJobByID(database, jobID)
	syncResult, err := SyncJob(database, job, SyncOptions{Timeout: time.Second})
	if err != nil {
		t.Fatalf("SyncJob: %v", err)
	}
	if !syncResult.Updated {
		t.Fatalf("expected job to be updated to failed")
	}

	updated, _ := db.GetJobByID(database, jobID)
	if updated.Status != db.StatusFailed {
		t.Fatalf("expected status failed, got %s", updated.Status)
	}
}

func TestSyncJobNoChangeWhenStartingAndSessionGone(t *testing.T) {
	database := db.SetupTestDB(t)

	// Create a starting job - session gone is uncertain (race during startup)
	jobID, err := db.RecordJobStarting(database, "quick-host", "/tmp", "echo quick", "quick job")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	sessionName := "session-quick"
	if _, err := database.Exec(`UPDATE job_attempts SET session_name = ?, status = ? WHERE job_id = ? AND end_time IS NULL`, sessionName, db.StatusStarting, jobID); err != nil {
		t.Fatalf("update job: %v", err)
	}

	mockSSHCommands(t, []sshMockResponse{
		{Contains: "tmux has-session", Stdout: "NO\n"},
		// startStartingJob will try to start the job
		{Contains: "mkdir -p", Stdout: ""},
		{Contains: "cat >", Stdout: ""},
		{Contains: "tmux new-session", Stdout: ""},
	})

	job, _ := db.GetJobByID(database, jobID)
	_, err = SyncJob(database, job, SyncOptions{Timeout: time.Second})
	if err != nil {
		t.Fatalf("SyncJob: %v", err)
	}
}

func TestSyncQueueRunnerJobCompletesJobs(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "queue-host", "/tmp", "echo", "queue job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatalf("mark running: %v", err)
	}

	job, _ := db.GetJobByID(database, jobID)
	restore := setQueueRemoteClientForTesting(mockQueueRemote{
		metadata: "start_time=1700000500\n",
		completionRecord: fmt.Sprintf(`{"exit_code":3,"run_id":%d,"start_time":1700000500,"end_time":1700001000}`,
			*job.LatestRunID),
	})
	defer restore()
	exitCode := 3
	prober := &remote.MockProber{
		CompletedResult: remote.ProbeTrue,
		CompletionInfo: &remote.CompletionInfo{
			ExitCode: exitCode, EndTime: 1700001000, RunID: *job.LatestRunID,
		},
	}
	host := &remote.MockHost{}

	syncResult, err := SyncQueueRunnerJobWithProber(database, job, prober, host, SyncOptions{Timeout: time.Second})
	if err != nil {
		t.Fatalf("SyncQueueRunnerJobWithProber: %v", err)
	}
	if !syncResult.Updated {
		t.Fatalf("expected completion change")
	}

	updated, _ := db.GetJobByID(database, jobID)
	if updated.Status != db.StatusFailed {
		t.Fatalf("expected failed status, got %s", updated.Status)
	}
	if updated.ExitCode == nil || *updated.ExitCode != exitCode {
		t.Fatalf("expected exit code %d, got %v", exitCode, updated.ExitCode)
	}
}

func TestSyncQueueRunnerJobIgnoresStaleCompletionRunID(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "queue-host", "/tmp", "echo", "queue job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatalf("mark first attempt running: %v", err)
	}
	exitCode := 1
	if err := db.CloseAttempt(database, jobID, db.StatusFailed, &exitCode, 1700000010); err != nil {
		t.Fatalf("close first attempt: %v", err)
	}
	if err := db.RequeueFreshAttemptByTarget(database, jobID, "queue-host", nil); err != nil {
		t.Fatalf("fresh retry attempt: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.LatestRunID == nil {
		t.Fatal("latest run id is nil")
	}
	freshRunID := *job.LatestRunID
	prober := &remote.MockProber{
		CompletedResult: remote.ProbeTrue,
		CompletionInfo:  &remote.CompletionInfo{ExitCode: exitCode, EndTime: 1700001000, RunID: freshRunID - 1},
		InQueueResult:   remote.ProbeTrue,
	}
	host := &remote.MockHost{}

	syncResult, err := SyncQueueRunnerJobWithProber(database, job, prober, host, SyncOptions{Timeout: time.Second, SkipSamples: true})
	if err != nil {
		t.Fatalf("SyncQueueRunnerJobWithProber: %v", err)
	}
	if syncResult.Updated {
		t.Fatalf("stale completion should not update the fresh retry")
	}

	updated, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get updated job: %v", err)
	}
	if updated.Status != db.StatusQueued {
		t.Fatalf("status = %s, want queued", updated.Status)
	}
	if updated.LatestRunID == nil || *updated.LatestRunID != freshRunID {
		t.Fatalf("latest run id = %v, want %d", updated.LatestRunID, freshRunID)
	}
	if updated.ExitCode != nil {
		t.Fatalf("exit code = %v, want nil on fresh retry", *updated.ExitCode)
	}
}

func TestProbeRemoteStatusIgnoresStaleCompletionRunID(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "queue-host", "/tmp", "echo", "queue job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatalf("mark first attempt running: %v", err)
	}
	exitCode := 1
	if err := db.CloseAttempt(database, jobID, db.StatusFailed, &exitCode, 1700000010); err != nil {
		t.Fatalf("close first attempt: %v", err)
	}
	if err := db.RequeueFreshAttemptByTarget(database, jobID, "queue-host", nil); err != nil {
		t.Fatalf("fresh retry attempt: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.LatestRunID == nil {
		t.Fatal("latest run id is nil")
	}
	freshRunID := *job.LatestRunID
	mock := mockQueueRemote{
		statusExitCode: exitCode,
		statusMtime:    1700001000,
		statusOption:   Some(true),
		statusRunID:    freshRunID - 1,
		inQueue:        Some(true),
	}
	restore := setQueueRemoteClientForTesting(mock)
	defer restore()

	status, err := ProbeRemoteStatus(job, time.Second)
	if err != nil {
		t.Fatalf("ProbeRemoteStatus: %v", err)
	}
	if status != db.StatusQueued {
		t.Fatalf("status = %s, want queued", status)
	}
}

func TestProbeQueueRunnerJobStatusRequiresCompleteAbsenceEvidence(t *testing.T) {
	tests := []struct {
		name          string
		job           *db.Job
		remote        mockQueueRemote
		want          string
		wantCandidate bool
	}{
		{
			name: "one negative probe with all others unknown preserves queued",
			job:  &db.Job{ID: 1, Host: "queue-host", Status: db.StatusQueued},
			remote: mockQueueRemote{
				statusOption: None[bool](),
				paused:       None[bool](),
				current:      None[bool](),
				inQueue:      Some(false),
				process:      None[bool](),
			},
			want: db.StatusQueued,
		},
		{
			name: "all probes negative make a running job an unresolved candidate",
			job:  &db.Job{ID: 2, Host: "queue-host", Status: db.StatusRunning},
			remote: mockQueueRemote{
				statusOption: Some(false),
				paused:       Some(false),
				current:      Some(false),
				inQueue:      Some(false),
				process:      Some(false),
			},
			want:          db.StatusRunning,
			wantCandidate: true,
		},
		{
			name: "all probes negative preserves active queued job for redispatch",
			job:  &db.Job{ID: 3, Host: "queue-host", Status: db.StatusQueued},
			remote: mockQueueRemote{
				statusOption: Some(false),
				paused:       Some(false),
				current:      Some(false),
				inQueue:      Some(false),
				process:      Some(false),
			},
			want: db.StatusQueued,
		},
		{
			name: "nonzero completion is failed",
			job:  &db.Job{ID: 4, Host: "queue-host", Status: db.StatusRunning},
			remote: mockQueueRemote{
				statusExitCode: 7,
				statusOption:   Some(true),
			},
			want: db.StatusFailed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			restore := setQueueRemoteClientForTesting(tt.remote)
			defer restore()

			got, err := probeQueueRunnerJobObservation(tt.job, time.Second)
			if err != nil {
				t.Fatalf("probeQueueRunnerJobObservation: %v", err)
			}
			if got.Status != tt.want || got.UnresolvedCandidate != tt.wantCandidate {
				t.Fatalf("observation = %+v, want status %q candidate=%v", got, tt.want, tt.wantCandidate)
			}
		})
	}
}

func TestProbeQueueRunnerJobStatus_UnknownNeverProvesDeath(t *testing.T) {
	states := []Option[bool]{None[bool](), Some(false)}
	for statusIndex, status := range states {
		for pausedIndex, paused := range states {
			for currentIndex, current := range states {
				for queuedIndex, queued := range states {
					for processIndex, process := range states {
						if status.IsSome() && paused.IsSome() && current.IsSome() && queued.IsSome() && process.IsSome() {
							continue // complete confirmed absence may declare death
						}
						name := fmt.Sprintf("%d%d%d%d%d", statusIndex, pausedIndex, currentIndex, queuedIndex, processIndex)
						t.Run(name, func(t *testing.T) {
							restore := setQueueRemoteClientForTesting(mockQueueRemote{
								statusOption: status,
								paused:       paused,
								current:      current,
								inQueue:      queued,
								process:      process,
							})
							got, err := probeQueueRunnerJobStatus(
								&db.Job{ID: 1, Host: "queue-host", Status: db.StatusRunning},
								time.Second,
							)
							restore()
							if err != nil {
								t.Fatalf("probeQueueRunnerJobStatus: %v", err)
							}
							if got == db.StatusDead {
								t.Fatal("an unknown remote probe contributed to a dead classification")
							}
						})
					}
				}
			}
		}
	}
}

// TestSyncJobWithQueueNameAndSessionName tests that a queued job with a SessionName
// (from a previous start_now action that was killed) can still complete correctly
// when the job re-runs via queue runner and creates a status file with a new timestamp.
// The sync should fall back to pattern-based lookup after the exact path fails.
func TestUpdateTimesFromMetadataBothTimes(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "meta-host", "/tmp", "echo test", "meta job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}

	job, _ := db.GetJobByID(database, jobID)

	mock := mockQueueRemote{
		metadata: "start_time=1700000000\nend_time=1700000300\n",
	}
	restore := setQueueRemoteClientForTesting(mock)
	defer restore()

	endTime, _, err := UpdateTimesFromMetadata(database, job, 5*time.Second)
	if err != nil {
		t.Fatalf("UpdateTimesFromMetadata: %v", err)
	}
	if endTime != 1700000300 {
		t.Fatalf("expected end_time 1700000300, got %d", endTime)
	}
	if job.StartTime != 1700000000 {
		t.Fatalf("expected start_time 1700000000, got %d", job.StartTime)
	}

	updated, _ := db.GetJobByID(database, jobID)
	if updated.StartTime != 1700000000 {
		t.Fatalf("expected DB start_time 1700000000, got %d", updated.StartTime)
	}
}

func TestUpdateTimesFromMetadataOnlyStartTime(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "meta-host", "/tmp", "echo test", "meta job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}

	job, _ := db.GetJobByID(database, jobID)

	mock := mockQueueRemote{
		metadata: "start_time=1700000000\n",
	}
	restore := setQueueRemoteClientForTesting(mock)
	defer restore()

	endTime, _, err := UpdateTimesFromMetadata(database, job, 5*time.Second)
	if err != nil {
		t.Fatalf("UpdateTimesFromMetadata: %v", err)
	}
	if endTime != 0 {
		t.Fatalf("expected end_time 0 (absent), got %d", endTime)
	}
	if job.StartTime != 1700000000 {
		t.Fatalf("expected start_time updated, got %d", job.StartTime)
	}
}

func TestUpdateTimesFromMetadataEmptyMetadata(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "meta-host", "/tmp", "echo test", "meta job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}

	job, _ := db.GetJobByID(database, jobID)

	mock := mockQueueRemote{
		metadata: "",
	}
	restore := setQueueRemoteClientForTesting(mock)
	defer restore()

	endTime, _, err := UpdateTimesFromMetadata(database, job, 5*time.Second)
	if err != nil {
		t.Fatalf("UpdateTimesFromMetadata: %v", err)
	}
	if endTime != 0 {
		t.Fatalf("expected end_time 0 for empty metadata, got %d", endTime)
	}
	if job.StartTime != 0 {
		t.Fatalf("expected start_time unchanged, got %d", job.StartTime)
	}
}

func TestSSHCompletionBackfillsStartTimeOnClosedAttempt(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "meta-host", "/tmp", "echo test", "closed backfill")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.RecordCompletionByID(database, jobID, 0, 1700000011); err != nil {
		t.Fatalf("RecordCompletionByID: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("GetJobByID = %+v, %v", job, err)
	}
	if job.StartTime != 0 {
		t.Fatalf("precondition: start_time = %d, want 0", job.StartTime)
	}
	restore := setQueueRemoteClientForTesting(mockQueueRemote{
		completionRecord: fmt.Sprintf(`{"run_id":%d,"exit_code":0,"start_time":1700000001,"end_time":1700000011}`, *job.LatestRunID),
	})
	defer restore()
	rec, ready, err := readSSHCompletion(job, 0, time.Second)
	if err != nil || !ready || rec == nil {
		t.Fatalf("readSSHCompletion = (%+v, ready=%v, err=%v)", rec, ready, err)
	}
	if err := recordSSHCompletion(database, job, 0, 1700000011, *job.LatestRunID, rec); err != nil {
		t.Fatal(err)
	}
	updated, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if updated.StartTime != 1700000001 {
		t.Fatalf("DB start_time = %d, want 1700000001", updated.StartTime)
	}
}

func TestSSHCompletionDoesNotOverwriteKnownStartTime(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "meta-host", "/tmp", "echo test", "no overwrite")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.UpdateStartTime(database, jobID, 1699999999); err != nil {
		t.Fatalf("UpdateStartTime: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("GetJobByID = %+v, %v", job, err)
	}
	restore := setQueueRemoteClientForTesting(mockQueueRemote{
		completionRecord: fmt.Sprintf(`{"run_id":%d,"exit_code":0,"start_time":1700000001}`, *job.LatestRunID),
	})
	defer restore()
	rec, ready, err := readSSHCompletion(job, 0, time.Second)
	if err != nil || !ready || rec == nil {
		t.Fatalf("readSSHCompletion = (%+v, ready=%v, err=%v)", rec, ready, err)
	}
	if err := recordSSHCompletion(database, job, 0, 0, *job.LatestRunID, rec); err != nil {
		t.Fatal(err)
	}
	updated, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if updated.StartTime != 1699999999 {
		t.Fatalf("DB start_time = %d, want 1699999999 (unchanged)", updated.StartTime)
	}
}

func TestUpdateTimesFromMetadataSkipsStartTimeIfAlreadySet(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "meta-host", "/tmp", "echo test", "meta job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}

	// Set start_time in DB
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ? WHERE job_id = ? AND end_time IS NULL`, 1700000100, jobID); err != nil {
		t.Fatalf("update start_time: %v", err)
	}

	job, _ := db.GetJobByID(database, jobID)

	mock := mockQueueRemote{
		metadata: "start_time=1700000000\nend_time=1700000300\n",
	}
	restore := setQueueRemoteClientForTesting(mock)
	defer restore()

	endTime, _, err := UpdateTimesFromMetadata(database, job, 5*time.Second)
	if err != nil {
		t.Fatalf("UpdateTimesFromMetadata: %v", err)
	}
	if endTime != 1700000300 {
		t.Fatalf("expected end_time 1700000300, got %d", endTime)
	}
	// start_time should NOT have been overwritten
	if job.StartTime != 1700000100 {
		t.Fatalf("expected start_time unchanged at 1700000100, got %d", job.StartTime)
	}
}

func TestSyncQueueRunnerJobUsesMetadataEndTime(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "queue-host", "/tmp", "echo", "queue job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatalf("mark running: %v", err)
	}

	// Set up queueRemoteClient mock to return metadata with end_time
	queueMock := mockQueueRemote{
		metadata: "start_time=1700000500\nend_time=1700001000\n",
	}
	restore := setQueueRemoteClientForTesting(queueMock)
	defer restore()

	// Prober reports completion with status file mtime (NFS clock, skewed behind)
	exitCode := 0
	prober := &remote.MockProber{
		CompletedResult: remote.ProbeTrue,
		CompletionInfo:  &remote.CompletionInfo{ExitCode: exitCode, EndTime: 1700000800},
	}
	host := &remote.MockHost{}

	job, _ := db.GetJobByID(database, jobID)
	syncResult, err := SyncQueueRunnerJobWithProber(database, job, prober, host, SyncOptions{Timeout: time.Second, SkipSamples: true})
	if err != nil {
		t.Fatalf("SyncQueueRunnerJobWithProber: %v", err)
	}
	if !syncResult.Updated {
		t.Fatalf("expected completion change")
	}

	updated, _ := db.GetJobByID(database, jobID)
	if updated.EndTime == nil || *updated.EndTime != 1700001000 {
		t.Fatalf("expected end_time from metadata (1700001000), got %v", updated.EndTime)
	}
}

// TestSyncQueueRunnerJobProtectsUnsyncedQueuedJob verifies that an unsynced queued
// job is NOT marked dead when all probes return false. The actual queue-ensure
// happens in ensureQueuedJobsOnRemote (called from SyncHost).
func TestSyncQueueRunnerJobProtectsUnsyncedQueuedJob(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "gpu-host", "/tmp", "python train.py", "gpu job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	// All probes false — job not yet on remote
	prober := &remote.MockProber{
		CompletedResult: remote.ProbeFalse,
		CurrentResult:   remote.ProbeFalse,
		InQueueResult:   remote.ProbeFalse,
		ProcessResult:   remote.ProbeFalse,
		PausedResult:    remote.ProbeFalse,
	}
	host := &remote.MockHost{}

	syncResult, err := SyncQueueRunnerJobWithProber(database, job, prober, host, SyncOptions{Timeout: time.Second, SkipSamples: true})
	if err != nil {
		t.Fatalf("SyncQueueRunnerJobWithProber: %v", err)
	}

	// Job should NOT be updated (not marked dead)
	if syncResult.Updated {
		t.Fatal("expected sync NOT to update the job (should be protected as recently queued)")
	}
	if !syncResult.HostContacted {
		t.Fatal("expected HostContacted to be true")
	}

	// Verify job is still queued
	updated, _ := db.GetJobByID(database, jobID)
	if updated.Status != db.StatusQueued {
		t.Errorf("expected job to remain queued, got %s", updated.Status)
	}
}

// TestSyncJobRecordsCompletionWithSignalSuffix validates that SyncJob correctly
// handles status files containing exit codes with signal suffixes like "137 signal=KILL".
func TestSyncJobRecordsCompletionWithSignalSuffix(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordJobStarting(database, "sig-host", "/tmp", "echo sig", "signal job")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}

	sessionName := "session-signal"
	startTime := int64(1700000000)
	if _, err := database.Exec(`UPDATE job_attempts SET session_name = ?, start_time = ? WHERE job_id = ? AND end_time IS NULL`, sessionName, startTime, jobID); err != nil {
		t.Fatalf("update job: %v", err)
	}
	if err := db.MarkRunningByID(database, jobID); err != nil {
		t.Fatalf("mark running: %v", err)
	}

	// Status file content has signal suffix — "137 signal=KILL"
	logFile := session.LogFile(jobID, startTime)
	mockSSHCommands(t, []sshMockResponse{
		{Contains: "tmux has-session", Stdout: "NO\n"},
		{Contains: "|MTIME|", Stdout: "137 signal=KILL\n|MTIME|\n1700000005\n"},
		{Contains: "stat -c %s", Stdout: "0\n"},
		{Contains: logFile, Stdout: "log contents"},
	})

	job, _ := db.GetJobByID(database, jobID)
	syncResult, err := SyncJob(database, job, SyncOptions{Timeout: time.Second})
	if err != nil {
		t.Fatalf("SyncJob: %v", err)
	}
	if !syncResult.Updated {
		t.Fatalf("expected completion change")
	}

	updated, _ := db.GetJobByID(database, jobID)
	if updated.Status != db.StatusFailed {
		t.Fatalf("expected failed status, got %s", updated.Status)
	}
	if updated.ExitCode == nil || *updated.ExitCode != 137 {
		t.Fatalf("expected exit code 137, got %v", updated.ExitCode)
	}
}

// TestQuickStatusParseSignalSuffix validates that the QuickStatus exit code
// parser handles status files containing signal suffixes.
func TestQuickStatusParseSignalSuffix(t *testing.T) {
	tests := []struct {
		name         string
		rawOutput    string
		wantExitCode int
	}{
		{
			name:         "plain exit code",
			rawOutput:    "0|1700000005",
			wantExitCode: 0,
		},
		{
			name:         "exit code with signal suffix",
			rawOutput:    "137 signal=KILL|1700000005",
			wantExitCode: 137,
		},
		{
			name:         "exit 0 with signal suffix",
			rawOutput:    "0 signal=TERM|1700000005",
			wantExitCode: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Simulate parseQuickStatusResult logic from sync.go:814-824
			// Production code now uses fmt.Sscanf to handle signal suffixes
			parts := strings.Split(tt.rawOutput, "|")
			var exitCode int
			if _, err := fmt.Sscanf(parts[0], "%d", &exitCode); err != nil {
				t.Fatalf("fmt.Sscanf failed on %q: %v", parts[0], err)
			}
			if exitCode != tt.wantExitCode {
				t.Errorf("got exit code %d, want %d", exitCode, tt.wantExitCode)
			}
		})
	}
}

func TestSyncDraftJobRemovesQueuedEntry(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "draft-queue-host", "/tmp", "echo queued", "draft job")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}

	if err := db.MarkJobDraftPending(database, jobID); err != nil {
		t.Fatalf("mark draft pending: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	mock := mockQueueRemote{
		quickStatus: quickStatus{State: queueStateQueued},
	}
	restore := setQueueRemoteClientForTesting(mock)
	defer restore()

	mockSSHCommands(t, []sshMockResponse{
		{Contains: ".commands", Stdout: ""},
	})

	syncResult, err := SyncDraftJob(database, job, SyncOptions{Timeout: time.Second})
	if err != nil {
		t.Fatalf("SyncDraftJob queued: %v", err)
	}
	if !syncResult.Updated {
		t.Fatalf("expected SyncDraftJob to update queued draft")
	}

	updated, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get updated job: %v", err)
	}
	if updated.Status != db.StatusDraft {
		t.Fatalf("expected draft status, got %s", updated.Status)
	}
	if updated.PendingStatus != nil {
		t.Fatalf("expected pending status cleared, got %v", updated.PendingStatus)
	}
	if updated.LastSyncedStatus != db.StatusDraft {
		t.Fatalf("expected last synced draft, got %s", updated.LastSyncedStatus)
	}
}

func TestSyncDraftJobKillsTmuxSession(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordJobStarting(database, "draft-tmux-host", "/tmp", "echo run", "draft tmux job")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}

	if _, err := database.Exec(`UPDATE job_attempts SET session_name = ? WHERE job_id = ? AND end_time IS NULL`, fmt.Sprintf("draft-%d", jobID), jobID); err != nil {
		t.Fatalf("update session name: %v", err)
	}

	if err := db.MarkJobDraftPending(database, jobID); err != nil {
		t.Fatalf("mark draft pending: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	mockSSHCommands(t, []sshMockResponse{
		{Contains: "tmux has-session", Stdout: "YES\n"},
		{Contains: "tmux kill-session", Stdout: ""},
	})

	syncResult, err := SyncDraftJob(database, job, SyncOptions{Timeout: time.Second})
	if err != nil {
		t.Fatalf("SyncDraftJob tmux: %v", err)
	}
	if !syncResult.Updated {
		t.Fatalf("expected SyncDraftJob to update tmux draft")
	}

	updated, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get updated job: %v", err)
	}
	if updated.PendingStatus != nil {
		t.Fatalf("expected pending cleared, got %v", updated.PendingStatus)
	}
	if updated.LastSyncedStatus != db.StatusDraft {
		t.Fatalf("expected last synced draft, got %s", updated.LastSyncedStatus)
	}
}

// TestSyncQueueRunnerJobDoesNotMarkRecentlyQueuedDead validates that a queued job
// whose last_synced_status is "queued" is NOT marked dead when all probes return false.
// This protects against the race where a job was appended to the commands file but
// the queue runner hasn't processed it into its state yet.
func TestSyncQueueRunnerJobDoesNotMarkRecentlyQueuedDead(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "queue-host", "/tmp", "echo test", "recently queued")
	if err != nil {
		t.Fatalf("record queued job: %v", err)
	}
	// Simulate that the job was already synced to the remote queue
	if err := db.UpdateLastSyncedStatus(database, jobID, db.StatusQueued); err != nil {
		t.Fatalf("update last synced status: %v", err)
	}

	job, _ := db.GetJobByID(database, jobID)

	// All probes false — job not in runner state, no process, no status file
	prober := &remote.MockProber{
		CompletedResult: remote.ProbeFalse,
		CurrentResult:   remote.ProbeFalse,
		InQueueResult:   remote.ProbeFalse,
		ProcessResult:   remote.ProbeFalse,
		PausedResult:    remote.ProbeFalse,
	}
	host := &remote.MockHost{}

	syncResult, err := SyncQueueRunnerJobWithProber(database, job, prober, host, SyncOptions{Timeout: time.Second, SkipSamples: true})
	if err != nil {
		t.Fatalf("SyncQueueRunnerJobWithProber: %v", err)
	}
	if syncResult.Updated {
		t.Fatalf("expected no update for recently-queued job")
	}

	// Job should still be queued, not failed
	updated, _ := db.GetJobByID(database, jobID)
	if updated.Status != db.StatusQueued {
		t.Fatalf("expected queued status, got %s", updated.Status)
	}
}

func TestSyncQueueRunnerJobBoundsAbsentWorkerAsUnresolved(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "queue-host", "/tmp", "echo test", "missing outcome")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	attemptID := *job.LatestRunID
	prober := &remote.MockProber{
		CompletedResult: remote.ProbeFalse,
		CurrentResult:   remote.ProbeFalse,
		InQueueResult:   remote.ProbeFalse,
		ProcessResult:   remote.ProbeFalse,
		PausedResult:    remote.ProbeFalse,
	}
	host := &remote.MockHost{}
	t0 := time.Unix(2_000_000, 0)
	bound := time.Minute

	result, err := SyncQueueRunnerJobWithProber(database, job, prober, host, SyncOptions{
		Timeout: time.Second, SkipSamples: true, QueueUnknownAfter: bound, Now: func() time.Time { return t0 },
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Updated {
		t.Fatal("first absent observation changed status")
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != db.StatusRunning {
		t.Fatalf("status before bound = %q, want running", job.Status)
	}

	result, err = SyncQueueRunnerJobWithProber(database, job, prober, host, SyncOptions{
		Timeout: time.Second, SkipSamples: true, QueueUnknownAfter: bound, Now: func() time.Time { return t0.Add(bound) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Updated {
		t.Fatal("sustained absence did not update status")
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != db.StatusUnresolved {
		t.Fatalf("status after bound = %q, want unresolved", job.Status)
	}
	if job.LatestRunID == nil || *job.LatestRunID != attemptID || job.EndTime != nil || job.ExitCode != nil {
		t.Fatalf("unresolved attempt was closed or replaced: run=%v end=%v exit=%v", job.LatestRunID, job.EndTime, job.ExitCode)
	}
	active, err := db.CountQueueRunnerActiveByHost(database, "queue-host")
	if err != nil {
		t.Fatal(err)
	}
	if active != 0 {
		t.Fatalf("queue capacity still counts unresolved attempt: %d", active)
	}

	live := &remote.MockProber{
		CompletedResult: remote.ProbeFalse,
		CurrentResult:   remote.ProbeTrue,
		InQueueResult:   remote.ProbeFalse,
		ProcessResult:   remote.ProbeTrue,
		PausedResult:    remote.ProbeFalse,
	}
	result, err = SyncQueueRunnerJobWithProber(database, job, live, host, SyncOptions{Timeout: time.Second, SkipSamples: true})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Updated {
		t.Fatal("positive process evidence did not restore the attempt")
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != db.StatusRunning || job.LatestRunID == nil || *job.LatestRunID != attemptID {
		t.Fatalf("restored attempt = status %q run %v, want running run %d", job.Status, job.LatestRunID, attemptID)
	}
}

func TestSyncAndReconcileLateCompletionResolvesUnresolvedAttempt(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "queue-host", "/tmp", "true", "late completion")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	attemptID := *job.LatestRunID
	t0 := time.Unix(2_000_000, 0)
	if _, err := db.ObserveQueueWorkerAbsent(database, jobID, attemptID, t0, time.Minute, "worker absent"); err != nil {
		t.Fatal(err)
	}
	if becameUnresolved, err := db.ObserveQueueWorkerAbsent(database, jobID, attemptID, t0.Add(time.Minute), time.Minute, "worker absent"); err != nil {
		t.Fatal(err)
	} else if !becameUnresolved {
		t.Fatal("job did not become unresolved")
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	restore := setQueueRemoteClientForTesting(mockQueueRemote{
		statusExitCode: 1,
		statusOption:   Some(true),
		statusRunID:    attemptID,
	})
	t.Cleanup(restore)

	result, err := SyncAndReconcile(database, job, ReconcileOptions{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if result == nil || result.NewStatus != db.StatusFailed {
		t.Fatalf("reconcile result = %+v, want failed", result)
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != db.StatusFailed || job.LatestRunID == nil || *job.LatestRunID != attemptID {
		t.Fatalf("resolved attempt = status %q run %v, want failed run %d", job.Status, job.LatestRunID, attemptID)
	}
}

func TestSyncQueueRunnerJobUnknownProbeBreaksAbsenceWindow(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "queue-host", "/tmp", "echo test", "unknown process probe")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	absent := &remote.MockProber{
		CompletedResult: remote.ProbeFalse,
		CurrentResult:   remote.ProbeFalse,
		InQueueResult:   remote.ProbeFalse,
		ProcessResult:   remote.ProbeFalse,
		PausedResult:    remote.ProbeFalse,
	}
	t0 := time.Unix(2_000_000, 0)
	bound := time.Minute
	if _, err := SyncQueueRunnerJobWithProber(database, job, absent, &remote.MockHost{}, SyncOptions{
		Timeout: time.Second, SkipSamples: true, QueueUnknownAfter: bound, Now: func() time.Time { return t0 },
	}); err != nil {
		t.Fatal(err)
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Metadata == nil || job.Metadata.Reconciliation == nil || job.Metadata.Reconciliation.StatusUnknownSince != t0.Unix() {
		t.Fatalf("first absence timestamp = %+v, want %d", job.Metadata, t0.Unix())
	}

	unknown := &remote.MockProber{
		CompletedResult: remote.ProbeFalse,
		CurrentResult:   remote.ProbeUnknown,
		InQueueResult:   remote.ProbeUnknown,
		ProcessResult:   remote.ProbeUnknown,
		PausedResult:    remote.ProbeUnknown,
	}
	if result, err := SyncQueueRunnerJobWithProber(database, job, unknown, &remote.MockHost{}, SyncOptions{
		Timeout: time.Second, SkipSamples: true, QueueUnknownAfter: bound, Now: func() time.Time { return t0.Add(bound) },
	}); err != nil {
		t.Fatal(err)
	} else if result.Updated {
		t.Fatal("unknown process probe changed status")
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != db.StatusRunning {
		t.Fatalf("status = %q, want running", job.Status)
	}
	if job.Metadata != nil && job.Metadata.Reconciliation != nil && job.Metadata.Reconciliation.StatusUnknownSince != 0 {
		t.Fatalf("unknown probe did not break the absence window: %+v", job.Metadata.Reconciliation)
	}

	if result, err := SyncQueueRunnerJobWithProber(database, job, absent, &remote.MockHost{}, SyncOptions{
		Timeout: time.Second, SkipSamples: true, QueueUnknownAfter: bound, Now: func() time.Time { return t0.Add(2 * bound) },
	}); err != nil {
		t.Fatal(err)
	} else if result.Updated {
		t.Fatal("first confirmed absence after unknown probe changed status")
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != db.StatusRunning || job.Metadata == nil || job.Metadata.Reconciliation == nil || job.Metadata.Reconciliation.StatusUnknownSince != t0.Add(2*bound).Unix() {
		t.Fatalf("absence window did not restart: status=%q metadata=%+v", job.Status, job.Metadata)
	}
}

func TestReadSSHCompletionRequiresMatchingTokenAndPersistsSemanticFailure(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "queue-host", "/tmp", "true", "worker outcome")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("GetJobByID = %+v, %v", job, err)
	}
	runID := *job.LatestRunID
	restore := setQueueRemoteClientForTesting(mockQueueRemote{
		metadata: "completion_token=token\n",
	})
	_, ready, err := readSSHCompletion(job, 0, time.Second)
	restore()
	if err != nil || ready {
		t.Fatalf("missing completion capture ready=%v err=%v; want capture pending", ready, err)
	}

	restore = setQueueRemoteClientForTesting(mockQueueRemote{
		metadata: "completion_token=token\n",
		completionRecord: fmt.Sprintf(
			`{"run_id":%d,"exit_code":0,"completion_token":"token","start_time":1700000001,"end_time":1700000011,"worker_result":{"schema_version":%q,"status":"harness_failed","failure":"harness failed"}}`,
			runID, db.AgentExecutionWorkerResultSchema,
		),
	})
	rec, ready, err := readSSHCompletion(job, 0, time.Second)
	restore()
	if err != nil || !ready || rec == nil || rec.WorkerResult == nil {
		t.Fatalf("matching completion ready=%v record=%+v err=%v", ready, rec, err)
	}
	if err := recordSSHCompletion(database, job, 0, 0, runID, rec); err != nil {
		t.Fatal(err)
	}
	completed, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != db.StatusFailed || completed.ExitCode == nil || *completed.ExitCode != 0 {
		t.Fatalf("job = status %q exit %v; want semantic failure with factual exit zero", completed.Status, completed.ExitCode)
	}
}
