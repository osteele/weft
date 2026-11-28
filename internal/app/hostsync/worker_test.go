package hostsync

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/transferbw"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/osteele/weft/internal/agentdeploy"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/queuerunner"
)

func TestWorkerNoJobsNoSyncTime(t *testing.T) {
	database := db.SetupTestDB(t)
	testHost := "test-host-no-jobs"

	_, _ = database.Exec(`DELETE FROM host_syncs WHERE name = ?`, testHost)

	worker := New(database, nil, nil, nil)
	worker.Start()
	defer worker.Stop()

	worker.Request(Request{Host: testHost, Rate: RateRunning, Priority: true})

	time.Sleep(1 * time.Second)

	times, err := db.LoadHostSyncTimes(database)
	if err != nil {
		t.Fatalf("LoadHostSyncTimes: %v", err)
	}
	if _, ok := times[testHost]; ok {
		t.Errorf("sync time should not be recorded when there are no jobs to sync")
	}
}

func TestGetHostSyncRateUsesEffectiveStatus(t *testing.T) {
	queuedRunning := db.StatusRunning
	jobs := []*db.Job{
		{Status: db.StatusQueued, PendingStatus: &queuedRunning, Host: "test-host"},
	}

	if got := GetHostSyncRate(jobs); got != RateRunning {
		t.Fatalf("GetHostSyncRate() = %v, want %v", got, RateRunning)
	}
}

func TestGetHostSyncModePromotesUnsyncedQueuedInventoryJob(t *testing.T) {
	jobs := []*db.Job{
		{ID: 1, Host: "test-host", Status: db.StatusQueued},
	}

	if got := GetHostSyncMode(jobs); got != ops.SyncModeFull {
		t.Fatalf("GetHostSyncMode() = %v, want %v", got, ops.SyncModeFull)
	}
}

func TestGetHostSyncModeKeepsStatusForAlreadyDispatchedQueuedJob(t *testing.T) {
	jobs := []*db.Job{
		{ID: 1, Host: "test-host", Status: db.StatusQueued, LastSyncedStatus: db.StatusQueued, QueuedAt: time.Now().Unix()},
	}

	if got := GetHostSyncMode(jobs); got != ops.SyncModeStatus {
		t.Fatalf("GetHostSyncMode() = %v, want %v", got, ops.SyncModeStatus)
	}
}

func TestGetHostSyncModePromotesStaleDispatchedQueuedJob(t *testing.T) {
	jobs := []*db.Job{
		{
			ID:               1,
			Host:             "test-host",
			Status:           db.StatusQueued,
			LastSyncedStatus: db.StatusQueued,
			QueuedAt:         time.Now().Add(-queuedDispatchReconcileGrace - time.Second).Unix(),
		},
	}

	if got := GetHostSyncMode(jobs); got != ops.SyncModeFull {
		t.Fatalf("GetHostSyncMode() = %v, want %v", got, ops.SyncModeFull)
	}
}

func TestGetHostSyncModePromotesDispatchedQueuedJobWithoutQueuedAt(t *testing.T) {
	jobs := []*db.Job{
		{ID: 1, Host: "test-host", Status: db.StatusQueued, LastSyncedStatus: db.StatusQueued},
	}

	if got := GetHostSyncMode(jobs); got != ops.SyncModeFull {
		t.Fatalf("GetHostSyncMode() = %v, want %v", got, ops.SyncModeFull)
	}
}

func TestGetHostSyncModePromotesPendingQueuedInventoryJob(t *testing.T) {
	pending := db.StatusQueued
	jobs := []*db.Job{
		{ID: 1, Host: "test-host", Status: db.StatusQueued, LastSyncedStatus: db.StatusQueued, PendingStatus: &pending},
	}

	if got := GetHostSyncMode(jobs); got != ops.SyncModeFull {
		t.Fatalf("GetHostSyncMode() = %v, want %v", got, ops.SyncModeFull)
	}
}

func TestGetHostSyncModeIgnoresJobsThatCannotBeDispatched(t *testing.T) {
	pending := db.StatusCanceled
	jobs := []*db.Job{
		{ID: 1, Status: db.StatusQueued},
		{ID: 2, Host: "vastai:123", Status: db.StatusQueued},
		{ID: 3, Host: "test-host", Status: db.StatusQueued, PendingStatus: &pending},
	}

	if got := GetHostSyncMode(jobs); got != ops.SyncModeStatus {
		t.Fatalf("GetHostSyncMode() = %v, want %v", got, ops.SyncModeStatus)
	}
}

func TestBuildWarning(t *testing.T) {
	tests := []struct {
		name   string
		result Result
		want   string
	}{
		{
			name: "agent deploy failure",
			result: Result{
				QueueRunnerError: "agent deploy failed: version mismatch",
			},
			want: "agent deploy failed: version mismatch",
		},
		{
			name: "queue runner start failure",
			result: Result{
				QueueRunnerError: "queue runner start failed: tmux missing",
			},
			want: "queue runner start failed: tmux missing",
		},
		{
			name: "queue dispatch failure",
			result: Result{
				QueueDispatchError: "job 289 source sync failed",
			},
			want: "queue dispatch failed: job 289 source sync failed",
		},
		{
			name: "multiple failures collapse into one warning",
			result: Result{
				QueueRunnerError:   "agent deploy failed: version mismatch",
				QueueDispatchError: "job 289 source sync failed",
			},
			want: "agent deploy failed: version mismatch; queue dispatch failed: job 289 source sync failed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := BuildWarning(toHostSyncResult(tt.result))
			if got != tt.want {
				t.Fatalf("BuildWarning() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestWorkerRetriesIdleHostDeploymentAtBackoffBoundary(t *testing.T) {
	now := time.Unix(1_029, 0)
	worker := newDeployRetryTestWorker(t, &now)
	deployCalls := 0
	ensureAgentUpToDateFunc = func(_ string, _ inventory.HostSpec, opts agentdeploy.EnsureAgentOptions) (bool, error) {
		deployCalls++
		opts.OnDesiredVersion("desired-v1")
		opts.OnVerified("desired-v1")
		return true, nil
	}

	runDeployRetryTestTick(t, worker)
	if deployCalls != 0 {
		t.Fatal("deployment ran before retry boundary")
	}
	now = time.Unix(1_030, 0)
	result := runDeployRetryTestTick(t, worker)
	if deployCalls != 1 || !result.QueueStarted || result.QueueRunnerError != "" {
		t.Fatalf("idle recovery: calls=%d result=%#v", deployCalls, result)
	}
	state, err := db.GetHostAgentState(t.Context(), worker.database, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if state.DeployedVersion != "desired-v1" || state.DeployLastError != "" || state.DeployAttempts != 0 {
		t.Fatalf("idle recovery did not verify and clear failure: %#v", state)
	}
	now = time.Unix(1_100, 0)
	runDeployRetryTestTick(t, worker)
	if deployCalls != 1 {
		t.Fatal("normal status sync redeployed after recovery")
	}
}

func TestWorkerDeployRetryTickDuringAttemptHonorsNewBackoff(t *testing.T) {
	now := time.Unix(1_030, 0)
	worker := newDeployRetryTestWorker(t, &now)
	entered := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	deployCalls := 0
	ensureAgentUpToDateFunc = func(_ string, _ inventory.HostSpec, opts agentdeploy.EnsureAgentOptions) (bool, error) {
		deployCalls++
		opts.OnDesiredVersion("desired-v1")
		if deployCalls == 1 {
			close(entered)
			<-release
		}
		return false, errors.New("retry compile failed")
	}

	worker.processQueue()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("deployment did not start")
	}
	// The old failure is still due while the attempt is blocked.
	worker.processQueue()
	close(release)
	worker.wg.Wait()
	result := <-worker.results
	if result.QueueRunnerError == "" {
		t.Fatal("failed recovery lost its diagnostic")
	}
	state, err := db.GetHostAgentState(t.Context(), worker.database, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if state.DeployAttempts != 2 || state.DeployNextRetryAt != 1_090 {
		t.Fatalf("new failure backoff = %#v", state)
	}

	now = time.Unix(1_089, 0)
	runDeployRetryTestTick(t, worker)
	if deployCalls != 1 {
		t.Fatal("tick during attempt bypassed the new retry boundary")
	}
	now = time.Unix(1_090, 0)
	runDeployRetryTestTick(t, worker)
	if deployCalls != 2 {
		t.Fatalf("deployment attempts at new boundary = %d, want 2", deployCalls)
	}
}

func TestWorkerRetriesDeployImmediatelyForChangedDesiredSource(t *testing.T) {
	now := time.Unix(1_001, 0)
	worker := newDeployRetryTestWorker(t, &now)
	localAgentVersionFunc = func(string, string) (string, error) { return "desired-v2", nil }
	ensureAgentUpToDateFunc = func(_ string, _ inventory.HostSpec, opts agentdeploy.EnsureAgentOptions) (bool, error) {
		opts.OnDesiredVersion("desired-v2")
		return false, errors.New("new target compile failed")
	}
	result := runDeployRetryTestTick(t, worker)
	if result.QueueRunnerError == "" {
		t.Fatal("changed target did not attempt deployment")
	}
	state, err := db.GetHostAgentState(t.Context(), worker.database, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if state.DeployTargetVersion != "desired-v2" || state.DeployAttempts != 1 || state.DeployNextRetryAt != 1_031 {
		t.Fatalf("changed target did not start a new failure streak: %#v", state)
	}
}

func TestAutomaticEnsureRunnerHonorsDeploymentBackoff(t *testing.T) {
	now := time.Unix(1_001, 0)
	worker := newDeployRetryTestWorker(t, &now)
	calls := 0
	ensureAgentUpToDateFunc = func(_ string, _ inventory.HostSpec, opts agentdeploy.EnsureAgentOptions) (bool, error) {
		calls++
		opts.OnDesiredVersion("desired-v1")
		return false, errors.New("compile failed again")
	}
	// Full sync and the monitor use this automatic entry point, even when
	// the worker's dedicated recovery dispatch is not selected.
	if _, err := EnsureQueueRunnerStartedQuietWithDatabase(worker.database, "host-alpha"); err == nil {
		t.Fatal("backoff was not surfaced to the automatic caller")
	}
	if calls != 0 {
		t.Fatal("automatic ensure bypassed the retry boundary")
	}
	now = time.Unix(1_030, 0)
	if _, err := EnsureQueueRunnerStartedQuietWithDatabase(worker.database, "host-alpha"); err == nil || calls != 1 {
		t.Fatalf("due attempt did not run: calls=%d error=%v", calls, err)
	}
}

func TestWorkerSuccessfulChangedTargetEndsRecoveryLoop(t *testing.T) {
	now := time.Unix(1_001, 0)
	worker := newDeployRetryTestWorker(t, &now)
	localAgentVersionFunc = func(string, string) (string, error) { return "desired-v2", nil }
	calls := 0
	ensureAgentUpToDateFunc = func(_ string, _ inventory.HostSpec, opts agentdeploy.EnsureAgentOptions) (bool, error) {
		calls++
		opts.OnDesiredVersion("desired-v2")
		opts.OnVerified("desired-v2")
		return true, nil
	}
	result := runDeployRetryTestTick(t, worker)
	if result.QueueRunnerError != "" || !result.QueueStarted {
		t.Fatalf("changed-target recovery failed: %+v", result)
	}
	state, err := db.GetHostAgentState(t.Context(), worker.database, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if state.DeployLastError != "" || state.DeployNextRetryAt != 0 || state.DeployedVersion != "desired-v2" {
		t.Fatalf("old target failure survived successful recovery: %+v", state)
	}
	now = time.Unix(1_100, 0)
	runDeployRetryTestTick(t, worker)
	if calls != 1 {
		t.Fatal("successful changed-target recovery starved normal sync")
	}
}

func newDeployRetryTestWorker(t *testing.T, now *time.Time) *Worker {
	t.Helper()
	originalFindHostSpec := findHostSpecFunc
	originalLocalAgentVersion := localAgentVersionFunc
	originalEnsureAgentUpToDate := ensureAgentUpToDateFunc
	originalLoadConfig := loadConfigFunc
	originalGetSlackWebhook := getSlackWebhookFunc
	originalDeployNotifyScript := deployNotifyScriptFunc
	originalBuildRunnerEnvPrefix := buildRunnerEnvPrefixFunc
	originalEnsureRunnerStarted := ensureRunnerStartedFunc
	originalNow := nowFunc

	database := db.SetupTestDB(t)
	worker := New(database, nil, nil, nil)
	t.Cleanup(func() {
		worker.cancel()
		worker.wg.Wait()
		findHostSpecFunc = originalFindHostSpec
		localAgentVersionFunc = originalLocalAgentVersion
		ensureAgentUpToDateFunc = originalEnsureAgentUpToDate
		loadConfigFunc = originalLoadConfig
		getSlackWebhookFunc = originalGetSlackWebhook
		deployNotifyScriptFunc = originalDeployNotifyScript
		buildRunnerEnvPrefixFunc = originalBuildRunnerEnvPrefix
		ensureRunnerStartedFunc = originalEnsureRunnerStarted
		nowFunc = originalNow
	})
	findHostSpecFunc = func(name string) *inventory.HostSpec {
		return &inventory.HostSpec{Name: name, OS: "linux", Arch: "amd64"}
	}
	localAgentVersionFunc = func(string, string) (string, error) { return "desired-v1", nil }
	nowFunc = func() time.Time { return *now }
	loadConfigFunc = func() (*config.Config, error) { return &config.Config{}, nil }
	getSlackWebhookFunc = func() (string, error) { return "", nil }
	deployNotifyScriptFunc = func(string, string) {}
	buildRunnerEnvPrefixFunc = func() string { return "" }
	ensureRunnerStartedFunc = func(string, string, string, string, time.Duration, queuerunner.SupervisorCheck, bool) (bool, error) {
		return true, nil
	}
	if err := db.RecordHostAgentDeployFailure(database, "host-alpha", "desired-v1", "compile failed", time.Unix(1_000, 0)); err != nil {
		t.Fatal(err)
	}
	worker.hostState["host-alpha"] = &hostSyncState{requestedMode: ops.SyncModeStatus}
	// Another observer owns status probes; these tests exercise the real
	// deployment path without making unrelated SSH status requests.
	ok, err := db.AcquireAutoLease(t.Context(), database, hostLeaseScope(ops.SyncModeStatus, "host-alpha"), "status-observer", time.Hour)
	if err != nil || !ok {
		t.Fatalf("status observer lease: acquired=%v err=%v", ok, err)
	}
	return worker
}

func runDeployRetryTestTick(t *testing.T, worker *Worker) Result {
	t.Helper()
	worker.mu.Lock()
	worker.hostState["host-alpha"].lastSync = time.Time{}
	worker.mu.Unlock()
	worker.processQueue()
	worker.wg.Wait()
	select {
	case result := <-worker.results:
		return result
	default:
		t.Fatal("worker tick produced no result")
		return Result{}
	}
}

func TestWorkerBlockedSourceResolverDoesNotBlockScheduling(t *testing.T) {
	now := time.Unix(1_001, 0)
	worker := newDeployRetryTestWorker(t, &now)
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	localAgentVersionFunc = func(string, string) (string, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		return "desired-v1", nil
	}
	// Keep the unrelated full sync local, but exercise request admission,
	// lease handling, completion accounting, and result delivery.
	ok, err := db.AcquireAutoLease(t.Context(), worker.database, hostLeaseScope(ops.SyncModeFull, "host-beta"), "other-observer", time.Hour)
	if err != nil || !ok {
		t.Fatalf("other observer lease: acquired=%v err=%v", ok, err)
	}
	worker.Start()
	t.Cleanup(worker.Stop)
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("source resolver was not reached")
	}
	configured := make(chan struct{})
	go func() {
		worker.SetCloudClients(nil)
		close(configured)
	}()
	select {
	case <-configured:
	case <-time.After(3 * time.Second):
		t.Fatal("source discovery held the configuration lock")
	}
	worker.Request(Request{Host: "host-beta", Priority: true})
	select {
	case result := <-worker.Results():
		if result.Host != "host-beta" || result.Error != nil {
			t.Fatalf("unrelated host did not complete while resolver blocked: %+v", result)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("source discovery blocked requests or result delivery")
	}
}

func TestHealthyHostRetryCheckDoesNotResolveSource(t *testing.T) {
	now := time.Unix(1_001, 0)
	worker := newDeployRetryTestWorker(t, &now)
	localAgentVersionFunc = func(string, string) (string, error) {
		t.Fatal("healthy host triggered source discovery")
		return "", nil
	}
	if hostAgentDeployRetryDue(t.Context(), worker.database, "host-beta") {
		t.Fatal("healthy host became a recovery candidate")
	}
}

func TestDeploymentRecoveryWorkerDiscoversPersistedIdleFailures(t *testing.T) {
	now := time.Unix(1_030, 0)
	worker := newDeployRetryTestWorker(t, &now)
	delete(worker.hostState, "host-alpha")
	ensureAgentUpToDateFunc = func(_ string, _ inventory.HostSpec, opts agentdeploy.EnsureAgentOptions) (bool, error) {
		opts.OnDesiredVersion("desired-v1")
		opts.OnVerified("desired-v1")
		return true, nil
	}
	worker.retryFailedDeployments()
	worker.wg.Wait()
	select {
	case result := <-worker.Results():
		if result.Host != "host-alpha" || !result.QueueStarted || result.QueueRunnerError != "" {
			t.Fatalf("idle persisted failure was not recovered: %+v", result)
		}
	default:
		t.Fatal("persisted host without a sync request was never dispatched")
	}
	state, err := db.GetHostAgentState(t.Context(), worker.database, "host-alpha")
	if err != nil || state == nil || state.DeployLastError != "" || state.DeployedVersion != "desired-v1" {
		t.Fatalf("recovered idle host state = %+v, err=%v", state, err)
	}
}

func TestDeploymentRecoveryRotatesPastBackoffHosts(t *testing.T) {
	now := time.Unix(1_001, 0)
	worker := newDeployRetryTestWorker(t, &now)
	worker.maxParallel = 1
	if err := db.RecordHostAgentDeployFailure(worker.database, "host-beta", "desired-v1", "older failure", time.Unix(900, 0)); err != nil {
		t.Fatal(err)
	}
	ensureAgentUpToDateFunc = func(host string, _ inventory.HostSpec, opts agentdeploy.EnsureAgentOptions) (bool, error) {
		if host != "host-beta" {
			t.Errorf("deployment ran on backed-off host %s", host)
		}
		opts.OnDesiredVersion("desired-v1")
		return false, errors.New("recovery attempted")
	}
	worker.retryFailedDeployments()
	worker.wg.Wait()
	first := <-worker.Results()
	if first.Host != "host-alpha" || first.QueueRunnerError != "" {
		t.Fatalf("first backoff check = %+v", first)
	}
	worker.retryFailedDeployments()
	worker.wg.Wait()
	second := <-worker.Results()
	if second.Host != "host-beta" || second.QueueRunnerError == "" {
		t.Fatalf("backoff host starved the next persisted failure: %+v", second)
	}
}

func toHostSyncResult(result Result) ops.HostSyncResult {
	return ops.HostSyncResult{
		QueueDispatchError: result.QueueDispatchError,
		QueueRunnerError:   result.QueueRunnerError,
	}
}

func TestWorkerLifetimeReleasesBlockedHostAndAllowsAnotherAttempt(t *testing.T) {
	previousLifetime := hostSyncLifetime
	hostSyncLifetime = 100 * time.Millisecond
	t.Cleanup(func() { hostSyncLifetime = previousLifetime })
	database := db.SetupTestDB(t)
	database.SetMaxOpenConns(1)
	worker := New(database, nil, nil, nil)
	t.Cleanup(func() { worker.cancel(); worker.wg.Wait() })
	held, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	worker.hostState["host-alpha"] = &hostSyncState{requestedMode: ops.SyncModeStatus}
	worker.processQueue()
	select {
	case result := <-worker.Results():
		if !errors.Is(result.Error, context.DeadlineExceeded) {
			t.Fatalf("blocked host result: %+v", result)
		}
	case <-time.After(3 * time.Second):
		worker.cancel()
		held.Close()
		worker.wg.Wait()
		t.Fatal("host retained its worker slot beyond the sync lifetime")
	}
	held.Close()
	worker.mu.Lock()
	if worker.inFlight != 0 || worker.hostState["host-alpha"].inProgress {
		worker.mu.Unlock()
		t.Fatal("deadline left the host or worker slot occupied")
	}
	worker.hostState["host-alpha"].lastSync = time.Time{}
	worker.mu.Unlock()
	// A different observer owns the next probe: the worker must accept a
	// new attempt, observe that lease and release its own slot without SSH.
	ok, err := db.AcquireAutoLease(t.Context(), database, hostLeaseScope(ops.SyncModeStatus, "host-alpha"), "other-observer", time.Hour)
	if err != nil || !ok {
		t.Fatalf("next observer lease: %v, %v", ok, err)
	}
	worker.processQueue()
	select {
	case result := <-worker.Results():
		if result.Host != "host-alpha" || result.Error != nil {
			t.Fatalf("next host attempt: %+v", result)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("host could not be observed again after its canceled attempt")
	}
	worker.wg.Wait()
	worker.mu.Lock()
	defer worker.mu.Unlock()
	if worker.inFlight != 0 || worker.hostState["host-alpha"].inProgress {
		t.Fatal("next attempt did not release its worker slot")
	}
}

func recordHostSyncPublishedNeed(t *testing.T, database *sql.DB, host string) (int64, string) {
	t.Helper()
	const artifactPath = "outputs/model.bin"
	producerID, err := db.RecordQueued(database, host, "/tmp/producer", "produce", "producer")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobProduces(database, producerID, []string{artifactPath}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateAttempt(database, producerID, host, nil, db.StatusRunning); err != nil {
		t.Fatal(err)
	}
	exitCode := 0
	if err := db.CloseAttempt(database, producerID, db.StatusCompleted, &exitCode, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	producer, err := db.GetJobByID(database, producerID)
	if err != nil || producer == nil || producer.LatestRunID == nil {
		t.Fatalf("read producer attempt: producer=%+v err=%v", producer, err)
	}
	runID := *producer.LatestRunID
	key := r2keys.JobAttemptOutputsPrefix(producerID, runID) + artifactPath
	now := time.Now().Unix()
	if _, err := db.UpsertAttemptPublicationState(database, &db.AttemptPublicationState{
		AttemptID: runID, JobID: producerID, Sequence: 1, ObservedAt: now,
		ExecutionState: db.PublicationExecutionComplete, ExecutionCompletedAt: &now,
		RequiredArtifactsState: db.PublicationStateReady, RequiredArtifactsReadyAt: &now,
		DrainState: db.PublicationStateReady, DrainCompletedAt: &now,
		Artifacts: []db.AttemptPublicationArtifact{{
			Name: "model", Path: artifactPath, State: db.PublicationStateReady,
			ReadyAt: &now, PayloadKey: key,
		}},
	}); err != nil {
		t.Fatal(err)
	}
	return producerID, fmt.Sprintf("%s:%d", artifactPath, producerID)
}

func TestWorkerUnplacedPlacementSkipsCordonedHostMetrics(t *testing.T) {
	inventory.UseTestHosts(t)
	database := db.SetupTestDB(t)
	if err := db.SetInventoryExecutionTargetCordoned(database, "host-gamma", true, "maintenance"); err != nil {
		t.Fatal(err)
	}
	oldMetrics := collectUnplacedMetrics
	t.Cleanup(func() { collectUnplacedMetrics = oldMetrics })
	probedEligibleHost := false
	collectUnplacedMetrics = func(_ *sql.DB, hosts []string, _ time.Duration) map[string]*placement.HostMetrics {
		for _, host := range hosts {
			if host == "host-gamma" {
				t.Fatal("cordoned host reached hostsync placement metrics collector")
			}
			if host == "host-alpha" {
				probedEligibleHost = true
			}
		}
		return nil
	}
	worker := New(database, nil, nil, &config.Config{})
	worker.checkUnplacedJobs()
	if !probedEligibleHost {
		t.Fatal("non-cordoned host was not probed")
	}
}

func TestWorkerUnplacedPlacementUsesNeedStagingGate(t *testing.T) {
	database := db.SetupTestDB(t)
	slowHost, fastHost := "slow-hostsync", "fast-hostsync"
	t.Cleanup(inventory.SetHosts([]inventory.HostSpec{
		{Name: slowHost, OS: "linux", Arch: "amd64", CPUCores: 16, Memory: "64GB"},
		{Name: fastHost, OS: "linux", Arch: "amd64", CPUCores: 16, Memory: "64GB"},
	}))
	_, slowNeed := recordHostSyncPublishedNeed(t, database, slowHost)
	_, fastNeed := recordHostSyncPublishedNeed(t, database, fastHost)
	jobID, err := db.RecordQueued(database, "", "/tmp/consumer", "consume", "consumer")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobNeeds(database, jobID, []string{slowNeed, fastNeed}); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		for _, observation := range []struct {
			host string
			size int64
		}{{slowHost, 10_000}, {fastHost, 100_000_000}} {
			if err := transferbw.RecordAttemptObservation(
				database, transferbw.R2Endpoint(), transferbw.OnPremEndpoint(observation.host),
				observation.size, time.Second, fmt.Sprintf("hostsync-%s-%d", observation.host, i),
			); err != nil {
				t.Fatal(err)
			}
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		if req.URL.Query().Get("list-type") != "2" {
			t.Errorf("unexpected R2 request: %s", req.URL)
			http.NotFound(w, req)
			return
		}
		prefix := req.URL.Query().Get("prefix")
		fmt.Fprintf(w, "<ListBucketResult><Contents><Key>%s</Key><Size>440000000</Size></Contents></ListBucketResult>", prefix)
	}))
	t.Cleanup(server.Close)
	r2Client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "fixture", AccessKeyID: "test", SecretAccessKey: "test"})
	if err != nil {
		t.Fatal(err)
	}

	oldMetrics := collectUnplacedMetrics
	t.Cleanup(func() { collectUnplacedMetrics = oldMetrics })
	collectUnplacedMetrics = func(_ *sql.DB, hosts []string, _ time.Duration) map[string]*placement.HostMetrics {
		metrics := make(map[string]*placement.HostMetrics, len(hosts))
		for _, host := range hosts {
			metrics[host] = &placement.HostMetrics{}
		}
		return metrics
	}
	worker := New(database, nil, r2Client, &config.Config{})
	worker.checkUnplacedJobs()
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Host != fastHost {
		t.Fatalf("assigned host = %q, want fast host %q (slow host %q must be gated)", job.Host, fastHost, slowHost)
	}
}
