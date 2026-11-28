package hostsync

import (
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/agentdeploy"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/queuerunner"
)

func TestEnsureQueueRunnerStartedSurfacesAgentDeployFailure(t *testing.T) {
	originalFindHostSpec := findHostSpecFunc
	originalEnsureAgentUpToDate := ensureAgentUpToDateFunc
	originalLoadConfig := loadConfigFunc
	originalGetSlackWebhook := getSlackWebhookFunc
	originalDeployNotifyScript := deployNotifyScriptFunc
	originalBuildRunnerEnvPrefix := buildRunnerEnvPrefixFunc
	originalEnsureRunnerStarted := ensureRunnerStartedFunc
	t.Cleanup(func() {
		findHostSpecFunc = originalFindHostSpec
		ensureAgentUpToDateFunc = originalEnsureAgentUpToDate
		loadConfigFunc = originalLoadConfig
		getSlackWebhookFunc = originalGetSlackWebhook
		deployNotifyScriptFunc = originalDeployNotifyScript
		buildRunnerEnvPrefixFunc = originalBuildRunnerEnvPrefix
		ensureRunnerStartedFunc = originalEnsureRunnerStarted
	})

	findHostSpecFunc = func(host string) *inventory.HostSpec {
		return &inventory.HostSpec{Name: host, OS: "linux", Arch: "amd64"}
	}
	loadConfigFunc = func() (*config.Config, error) { return &config.Config{}, nil }
	getSlackWebhookFunc = func() (string, error) { return "", nil }
	deployNotifyScriptFunc = func(host, webhook string) {}
	buildRunnerEnvPrefixFunc = func() string { return "" }
	ensureRunnerStartedFunc = func(host, envPrefix, r2Bucket, r2QueueHost string, setupTimeout time.Duration, _ queuerunner.SupervisorCheck, _ bool) (bool, error) {
		t.Fatal("runner should not start when agent deploy fails")
		return false, nil
	}
	ensureAgentUpToDateFunc = func(host string, spec inventory.HostSpec, opts agentdeploy.EnsureAgentOptions) (bool, error) {
		return false, os.ErrPermission
	}

	started, err := EnsureQueueRunnerStarted("studio")
	if err == nil {
		t.Fatal("expected error")
	}
	if started {
		t.Fatal("started = true, want false")
	}
	if !errors.Is(err, os.ErrPermission) {
		t.Fatalf("expected os.ErrPermission in error chain, got: %v", err)
	}
}

func TestEnsureQueueRunnerStartedPassesConfiguredR2Bucket(t *testing.T) {
	originalFindHostSpec := findHostSpecFunc
	originalEnsureAgentUpToDate := ensureAgentUpToDateFunc
	originalEnsureRcloneConfig := ensureRcloneConfigFunc
	originalLoadConfig := loadConfigFunc
	originalGetSlackWebhook := getSlackWebhookFunc
	originalDeployNotifyScript := deployNotifyScriptFunc
	originalBuildRunnerEnvPrefix := buildRunnerEnvPrefixFunc
	originalEnsureRunnerStarted := ensureRunnerStartedFunc
	t.Cleanup(func() {
		findHostSpecFunc = originalFindHostSpec
		ensureAgentUpToDateFunc = originalEnsureAgentUpToDate
		ensureRcloneConfigFunc = originalEnsureRcloneConfig
		loadConfigFunc = originalLoadConfig
		getSlackWebhookFunc = originalGetSlackWebhook
		deployNotifyScriptFunc = originalDeployNotifyScript
		buildRunnerEnvPrefixFunc = originalBuildRunnerEnvPrefix
		ensureRunnerStartedFunc = originalEnsureRunnerStarted
	})

	findHostSpecFunc = func(host string) *inventory.HostSpec {
		return &inventory.HostSpec{Name: host, OS: "linux", Arch: "amd64"}
	}
	ensureAgentUpToDateFunc = func(host string, spec inventory.HostSpec, opts agentdeploy.EnsureAgentOptions) (bool, error) {
		return false, nil
	}
	loadConfigFunc = func() (*config.Config, error) {
		return &config.Config{
			Hosts: map[string]config.HostConfig{"studio": {QueueTransport: "r2_pull"}},
			Vastai: config.VastaiConfig{
				R2: config.R2Config{
					Bucket:          "test-bucket",
					AccountID:       "account",
					AccessKeyID:     "key",
					SecretAccessKey: "secret",
				},
			},
		}, nil
	}
	getSlackWebhookFunc = func() (string, error) { return "", nil }
	deployNotifyScriptFunc = func(host, webhook string) {}
	buildRunnerEnvPrefixFunc = func() string { return "NOTIFY_MODE=1 " }

	rcloneCalled := false
	ensureRcloneConfigFunc = func(host string, cfg cloud.R2Config) error {
		rcloneCalled = true
		if cfg.Bucket != "test-bucket" {
			t.Fatalf("unexpected bucket %q", cfg.Bucket)
		}
		return nil
	}

	ensureRunnerStartedFunc = func(host, envPrefix, r2Bucket, r2QueueHost string, setupTimeout time.Duration, _ queuerunner.SupervisorCheck, _ bool) (bool, error) {
		if host != "studio" {
			t.Fatalf("host = %q, want studio", host)
		}
		if envPrefix != "NOTIFY_MODE=1 " {
			t.Fatalf("envPrefix = %q, want NOTIFY_MODE=1 ", envPrefix)
		}
		if r2Bucket != "test-bucket" {
			t.Fatalf("r2Bucket = %q, want test-bucket", r2Bucket)
		}
		if r2QueueHost != "studio" {
			t.Fatalf("r2QueueHost = %q, want studio", r2QueueHost)
		}
		return true, nil
	}

	started, err := EnsureQueueRunnerStarted("studio")
	if err != nil {
		t.Fatalf("EnsureQueueRunnerStarted: %v", err)
	}
	if !started {
		t.Fatal("started = false, want true")
	}
	if !rcloneCalled {
		t.Fatal("expected rclone config deployment")
	}
}

func TestEnsureQueueRunnerStartedPassesBenchmarkEnvPrefix(t *testing.T) {
	originalCheckSupervisor := checkQueueRunnerSupervisorFunc
	checkQueueRunnerSupervisorFunc = func(string, *inventory.HostSpec) (queuerunner.SupervisorCheck, error) {
		return queuerunner.SupervisorCheck{Supported: true, State: "not-installed"}, nil
	}
	t.Cleanup(func() { checkQueueRunnerSupervisorFunc = originalCheckSupervisor })
	originalFindHostSpec := findHostSpecFunc
	originalEnsureAgentUpToDate := ensureAgentUpToDateFunc
	originalLoadConfig := loadConfigFunc
	originalGetSlackWebhook := getSlackWebhookFunc
	originalDeployNotifyScript := deployNotifyScriptFunc
	originalBuildRunnerEnvPrefix := buildRunnerEnvPrefixFunc
	originalEnsureRunnerStarted := ensureRunnerStartedFunc
	t.Cleanup(func() {
		findHostSpecFunc = originalFindHostSpec
		ensureAgentUpToDateFunc = originalEnsureAgentUpToDate
		loadConfigFunc = originalLoadConfig
		getSlackWebhookFunc = originalGetSlackWebhook
		deployNotifyScriptFunc = originalDeployNotifyScript
		buildRunnerEnvPrefixFunc = originalBuildRunnerEnvPrefix
		ensureRunnerStartedFunc = originalEnsureRunnerStarted
	})

	findHostSpecFunc = func(host string) *inventory.HostSpec {
		return &inventory.HostSpec{
			Name: host,
			OS:   "darwin",
			Arch: "arm64",
			Benchmark: inventory.BenchmarkGateSpec{
				CPUThreshold: 15,
				RAMThreshold: 35,
			},
		}
	}
	ensureAgentUpToDateFunc = func(host string, spec inventory.HostSpec, opts agentdeploy.EnsureAgentOptions) (bool, error) {
		return false, nil
	}
	loadConfigFunc = func() (*config.Config, error) { return &config.Config{}, nil }
	getSlackWebhookFunc = func() (string, error) { return "https://hooks.example/test", nil }
	deployNotifyScriptFunc = func(host, webhook string) {}
	buildRunnerEnvPrefixFunc = func() string { return "NOTIFY_MODE=1 " }
	ensureRunnerStartedFunc = func(host, envPrefix, r2Bucket, r2QueueHost string, setupTimeout time.Duration, _ queuerunner.SupervisorCheck, _ bool) (bool, error) {
		if envPrefix != "NOTIFY_MODE=1 WEFT_BENCHMARK_CPU=15 WEFT_BENCHMARK_RAM=35 " {
			t.Fatalf("envPrefix = %q", envPrefix)
		}
		return true, nil
	}

	started, err := EnsureQueueRunnerStarted("studio")
	if err != nil {
		t.Fatalf("EnsureQueueRunnerStarted: %v", err)
	}
	if !started {
		t.Fatal("started = false, want true")
	}
}

func TestEnsureQueueRunnerStartedRestartsRunningAgentAfterDeploy(t *testing.T) {
	originalFindHostSpec := findHostSpecFunc
	originalEnsureAgentUpToDate := ensureAgentUpToDateFunc
	originalLoadConfig := loadConfigFunc
	originalGetSlackWebhook := getSlackWebhookFunc
	originalDeployNotifyScript := deployNotifyScriptFunc
	originalBuildRunnerEnvPrefix := buildRunnerEnvPrefixFunc
	originalEnsureRunnerStarted := ensureRunnerStartedFunc
	originalRestartRunner := restartRunnerFunc
	t.Cleanup(func() {
		findHostSpecFunc = originalFindHostSpec
		ensureAgentUpToDateFunc = originalEnsureAgentUpToDate
		loadConfigFunc = originalLoadConfig
		getSlackWebhookFunc = originalGetSlackWebhook
		deployNotifyScriptFunc = originalDeployNotifyScript
		buildRunnerEnvPrefixFunc = originalBuildRunnerEnvPrefix
		ensureRunnerStartedFunc = originalEnsureRunnerStarted
		restartRunnerFunc = originalRestartRunner
	})

	findHostSpecFunc = func(host string) *inventory.HostSpec {
		return &inventory.HostSpec{Name: host, OS: "linux", Arch: "amd64"}
	}
	ensureAgentUpToDateFunc = func(string, inventory.HostSpec, agentdeploy.EnsureAgentOptions) (bool, error) {
		return true, nil
	}
	loadConfigFunc = func() (*config.Config, error) { return &config.Config{}, nil }
	getSlackWebhookFunc = func() (string, error) { return "", nil }
	deployNotifyScriptFunc = func(string, string) {}
	buildRunnerEnvPrefixFunc = func() string { return "" }
	ensureRunnerStartedFunc = func(string, string, string, string, time.Duration, queuerunner.SupervisorCheck, bool) (bool, error) {
		return false, nil // already running
	}
	restarted := false
	restartRunnerFunc = func(host string) error {
		restarted = host == "studio"
		return nil
	}

	started, err := EnsureQueueRunnerStarted("studio")
	if err != nil {
		t.Fatalf("EnsureQueueRunnerStarted: %v", err)
	}
	if !started || !restarted {
		t.Fatalf("started=%v restarted=%v, want true/true", started, restarted)
	}
}

func TestEnsureQueueRunnerStartedRecordsVerifiedAgent(t *testing.T) {
	originalFindHostSpec := findHostSpecFunc
	originalLocalAgentVersion := localAgentVersionFunc
	originalEnsureAgentUpToDate := ensureAgentUpToDateFunc
	originalLoadConfig := loadConfigFunc
	originalGetSlackWebhook := getSlackWebhookFunc
	originalDeployNotifyScript := deployNotifyScriptFunc
	originalBuildRunnerEnvPrefix := buildRunnerEnvPrefixFunc
	originalEnsureRunnerStarted := ensureRunnerStartedFunc
	t.Cleanup(func() {
		findHostSpecFunc = originalFindHostSpec
		localAgentVersionFunc = originalLocalAgentVersion
		ensureAgentUpToDateFunc = originalEnsureAgentUpToDate
		loadConfigFunc = originalLoadConfig
		getSlackWebhookFunc = originalGetSlackWebhook
		deployNotifyScriptFunc = originalDeployNotifyScript
		buildRunnerEnvPrefixFunc = originalBuildRunnerEnvPrefix
		ensureRunnerStartedFunc = originalEnsureRunnerStarted
	})

	const (
		host    = "host-alpha"
		version = "verified123456"
	)
	findHostSpecFunc = func(name string) *inventory.HostSpec {
		return &inventory.HostSpec{Name: name, OS: "linux", Arch: "amd64"}
	}
	localAgentVersionFunc = func(string, string) (string, error) {
		return version, nil
	}
	ensureAgentUpToDateFunc = func(_ string, _ inventory.HostSpec, opts agentdeploy.EnsureAgentOptions) (bool, error) {
		if opts.OnVerified == nil {
			t.Fatal("OnVerified callback was not configured")
		}
		opts.OnVerified(version)
		return false, nil
	}
	loadConfigFunc = func() (*config.Config, error) { return &config.Config{}, nil }
	getSlackWebhookFunc = func() (string, error) { return "", nil }
	deployNotifyScriptFunc = func(host, webhook string) {}
	buildRunnerEnvPrefixFunc = func() string { return "" }
	ensureRunnerStartedFunc = func(host, envPrefix, r2Bucket, r2QueueHost string, setupTimeout time.Duration, _ queuerunner.SupervisorCheck, _ bool) (bool, error) {
		return false, nil
	}

	database := db.SetupTestDB(t)
	if _, err := EnsureQueueRunnerStartedQuietWithDatabase(database, host); err != nil {
		t.Fatalf("EnsureQueueRunnerStartedQuietWithDatabase: %v", err)
	}
	observations, err := db.ListHostAgentStates(database)
	if err != nil {
		t.Fatalf("ListHostAgentStates: %v", err)
	}
	if len(observations) != 1 || observations[0].Host != host || observations[0].DeployedVersion != version {
		t.Fatalf("observations = %#v", observations)
	}
}

func TestEnsureQueueRunnerStartedPersistsInitialRunnerStartFailure(t *testing.T) {
	originalFindHostSpec := findHostSpecFunc
	originalEnsureAgentUpToDate := ensureAgentUpToDateFunc
	originalLoadConfig := loadConfigFunc
	originalGetSlackWebhook := getSlackWebhookFunc
	originalDeployNotifyScript := deployNotifyScriptFunc
	originalBuildRunnerEnvPrefix := buildRunnerEnvPrefixFunc
	originalEnsureRunnerStarted := ensureRunnerStartedFunc
	t.Cleanup(func() {
		findHostSpecFunc = originalFindHostSpec
		ensureAgentUpToDateFunc = originalEnsureAgentUpToDate
		loadConfigFunc = originalLoadConfig
		getSlackWebhookFunc = originalGetSlackWebhook
		deployNotifyScriptFunc = originalDeployNotifyScript
		buildRunnerEnvPrefixFunc = originalBuildRunnerEnvPrefix
		ensureRunnerStartedFunc = originalEnsureRunnerStarted
	})
	findHostSpecFunc = func(host string) *inventory.HostSpec {
		return &inventory.HostSpec{Name: host, OS: "linux", Arch: "amd64"}
	}
	ensureAgentUpToDateFunc = func(_ string, _ inventory.HostSpec, opts agentdeploy.EnsureAgentOptions) (bool, error) {
		opts.OnDesiredVersion("current-agent")
		opts.OnVerified("current-agent")
		return false, nil
	}
	loadConfigFunc = func() (*config.Config, error) { return &config.Config{}, nil }
	getSlackWebhookFunc = func() (string, error) { return "", nil }
	deployNotifyScriptFunc = func(string, string) {}
	buildRunnerEnvPrefixFunc = func() string { return "" }
	startErr := errors.New("runner start failed")
	ensureRunnerStartedFunc = func(string, string, string, string, time.Duration, queuerunner.SupervisorCheck, bool) (bool, error) {
		return false, startErr
	}

	database := db.SetupTestDB(t)
	_, err := EnsureQueueRunnerStartedQuietWithDatabase(database, "host-alpha")
	if !errors.Is(err, startErr) {
		t.Fatalf("startup error = %v, want %v", err, startErr)
	}
	state, err := db.GetHostAgentState(t.Context(), database, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if state == nil || state.DeployTargetVersion != "current-agent" || state.DeployLastError != startErr.Error() || state.DeployAttempts != 1 {
		t.Fatalf("initial current-binary start failure was not persisted: %+v", state)
	}
}

func TestEnsureQueueRunnerStartedWithDatabaseRecordsVerifiedAgent(t *testing.T) {
	originalCheckSupervisor := checkQueueRunnerSupervisorFunc
	checkQueueRunnerSupervisorFunc = func(string, *inventory.HostSpec) (queuerunner.SupervisorCheck, error) {
		return queuerunner.SupervisorCheck{Supported: true, State: "not-installed"}, nil
	}
	t.Cleanup(func() { checkQueueRunnerSupervisorFunc = originalCheckSupervisor })
	originalFindHostSpec := findHostSpecFunc
	originalEnsureAgentUpToDate := ensureAgentUpToDateFunc
	originalLoadConfig := loadConfigFunc
	originalGetSlackWebhook := getSlackWebhookFunc
	originalDeployNotifyScript := deployNotifyScriptFunc
	originalBuildRunnerEnvPrefix := buildRunnerEnvPrefixFunc
	originalEnsureRunnerStarted := ensureRunnerStartedFunc
	t.Cleanup(func() {
		findHostSpecFunc = originalFindHostSpec
		ensureAgentUpToDateFunc = originalEnsureAgentUpToDate
		loadConfigFunc = originalLoadConfig
		getSlackWebhookFunc = originalGetSlackWebhook
		deployNotifyScriptFunc = originalDeployNotifyScript
		buildRunnerEnvPrefixFunc = originalBuildRunnerEnvPrefix
		ensureRunnerStartedFunc = originalEnsureRunnerStarted
	})

	findHostSpecFunc = func(host string) *inventory.HostSpec {
		return &inventory.HostSpec{Name: host, OS: "darwin", Arch: "arm64"}
	}
	loadConfigFunc = func() (*config.Config, error) { return &config.Config{}, nil }
	getSlackWebhookFunc = func() (string, error) { return "", nil }
	deployNotifyScriptFunc = func(host, webhook string) {}
	buildRunnerEnvPrefixFunc = func() string { return "" }
	ensureRunnerStartedFunc = func(host, envPrefix, r2Bucket, r2QueueHost string, setupTimeout time.Duration, _ queuerunner.SupervisorCheck, _ bool) (bool, error) {
		return true, nil
	}
	ensureAgentUpToDateFunc = func(host string, spec inventory.HostSpec, opts agentdeploy.EnsureAgentOptions) (bool, error) {
		if opts.OnVerified == nil {
			t.Fatal("deploy verification has no recorder")
		}
		opts.OnVerified("94fd107c03b0")
		return true, nil
	}

	database := db.SetupTestDB(t)
	if _, err := EnsureQueueRunnerStartedWithDatabase(database, "studio"); err != nil {
		t.Fatal(err)
	}
	states, err := db.ListHostAgentStates(database)
	if err != nil {
		t.Fatal(err)
	}
	if len(states) != 1 || states[0].Host != "studio" || states[0].DeployedVersion != "94fd107c03b0" {
		t.Fatalf("recorded agent states = %+v, want studio at the verified build", states)
	}
}

func TestEnsureQueueRunnerStartedRetriesFailedRestartWithCurrentBinary(t *testing.T) {
	originalFindHostSpec := findHostSpecFunc
	originalLocalVersion := localAgentVersionFunc
	originalEnsureAgent := ensureAgentUpToDateFunc
	originalLoadConfig := loadConfigFunc
	originalGetWebhook := getSlackWebhookFunc
	originalDeployNotify := deployNotifyScriptFunc
	originalBuildEnv := buildRunnerEnvPrefixFunc
	originalEnsureRunner := ensureRunnerStartedFunc
	originalRestart := restartRunnerFunc
	originalNow := nowFunc
	t.Cleanup(func() {
		findHostSpecFunc = originalFindHostSpec
		localAgentVersionFunc = originalLocalVersion
		ensureAgentUpToDateFunc = originalEnsureAgent
		loadConfigFunc = originalLoadConfig
		getSlackWebhookFunc = originalGetWebhook
		deployNotifyScriptFunc = originalDeployNotify
		buildRunnerEnvPrefixFunc = originalBuildEnv
		ensureRunnerStartedFunc = originalEnsureRunner
		restartRunnerFunc = originalRestart
		nowFunc = originalNow
	})
	nowFunc = func() time.Time { return time.Unix(2_000, 0) }
	findHostSpecFunc = func(host string) *inventory.HostSpec {
		return &inventory.HostSpec{Name: host, OS: "linux", Arch: "amd64"}
	}
	localAgentVersionFunc = func(string, string) (string, error) { return "desired-v3", nil }
	deployCalls := 0
	ensureAgentUpToDateFunc = func(_ string, _ inventory.HostSpec, opts agentdeploy.EnsureAgentOptions) (bool, error) {
		opts.OnDesiredVersion("desired-v3")
		opts.OnVerified("desired-v3")
		deployCalls++
		return deployCalls == 1, nil
	}
	loadConfigFunc = func() (*config.Config, error) { return &config.Config{}, nil }
	getSlackWebhookFunc = func() (string, error) { return "", nil }
	deployNotifyScriptFunc = func(string, string) {}
	buildRunnerEnvPrefixFunc = func() string { return "" }
	ensureRunnerStartedFunc = func(string, string, string, string, time.Duration, queuerunner.SupervisorCheck, bool) (bool, error) {
		return false, nil
	}
	restartCalls := 0
	restartErr := errors.New("restart command rejected")
	restartRunnerFunc = func(string) error {
		restartCalls++
		if restartCalls == 1 {
			return restartErr
		}
		return nil
	}

	database := db.SetupTestDB(t)
	if _, err := EnsureQueueRunnerStartedQuietWithDatabase(database, "host-alpha"); !errors.Is(err, restartErr) {
		t.Fatalf("initial restart error = %v, want %v", err, restartErr)
	}
	state, err := db.GetHostAgentState(t.Context(), database, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if state == nil || state.DeployedVersion != "desired-v3" || state.DeployAttempts != 1 || state.DeployLastError != restartErr.Error() {
		t.Fatalf("restart failure evidence = %+v", state)
	}

	nowFunc = func() time.Time { return time.Unix(2_030, 0) }
	started, err := EnsureQueueRunnerStartedQuietWithDatabase(database, "host-alpha")
	if err != nil || !started {
		t.Fatalf("recovery started=%v err=%v", started, err)
	}
	if restartCalls != 2 || deployCalls != 2 {
		t.Fatalf("recovery calls: restart=%d deploy=%d", restartCalls, deployCalls)
	}
	state, err = db.GetHostAgentState(t.Context(), database, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if state.DeployedVersion != "desired-v3" || state.DeployAttempts != 0 || state.DeployLastError != "" || state.DeployNextRetryAt != 0 {
		t.Fatalf("recovered deployment state = %+v", state)
	}
}

func TestEnsureQueueRunnerStartedHoldsDeploymentLockThroughRecovery(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	originalFindHostSpec := findHostSpecFunc
	originalEnsureAgent := ensureAgentUpToDateFunc
	originalLoadConfig := loadConfigFunc
	originalGetWebhook := getSlackWebhookFunc
	originalDeployNotify := deployNotifyScriptFunc
	originalBuildEnv := buildRunnerEnvPrefixFunc
	originalEnsureRunner := ensureRunnerStartedFunc
	originalRestart := restartRunnerFunc
	t.Cleanup(func() {
		findHostSpecFunc = originalFindHostSpec
		ensureAgentUpToDateFunc = originalEnsureAgent
		loadConfigFunc = originalLoadConfig
		getSlackWebhookFunc = originalGetWebhook
		deployNotifyScriptFunc = originalDeployNotify
		buildRunnerEnvPrefixFunc = originalBuildEnv
		ensureRunnerStartedFunc = originalEnsureRunner
		restartRunnerFunc = originalRestart
	})

	const host = "host-alpha"
	findHostSpecFunc = func(name string) *inventory.HostSpec {
		return &inventory.HostSpec{Name: name, OS: "linux", Arch: "amd64"}
	}
	deployEntered, releaseDeploy := make(chan struct{}), make(chan struct{})
	restartEntered, releaseRestart := make(chan struct{}), make(chan struct{})
	var deployOnce, restartOnce sync.Once
	releaseDeployRun := func() { deployOnce.Do(func() { close(releaseDeploy) }) }
	releaseRestartRun := func() { restartOnce.Do(func() { close(releaseRestart) }) }
	t.Cleanup(func() {
		releaseDeployRun()
		releaseRestartRun()
	})
	ensureAgentUpToDateFunc = func(_ string, _ inventory.HostSpec, opts agentdeploy.EnsureAgentOptions) (bool, error) {
		opts.OnDesiredVersion("desired-v4")
		close(deployEntered)
		<-releaseDeploy
		opts.OnVerified("desired-v4")
		return true, nil
	}
	loadConfigFunc = func() (*config.Config, error) { return &config.Config{}, nil }
	getSlackWebhookFunc = func() (string, error) { return "", nil }
	deployNotifyScriptFunc = func(string, string) {}
	buildRunnerEnvPrefixFunc = func() string { return "" }
	ensureRunnerStartedFunc = func(string, string, string, string, time.Duration, queuerunner.SupervisorCheck, bool) (bool, error) {
		return false, nil
	}
	restartRunnerFunc = func(string) error {
		close(restartEntered)
		<-releaseRestart
		return nil
	}
	database := db.SetupTestDB(t)
	done := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		defer close(done)
		_, err := EnsureQueueRunnerStartedQuietWithDatabase(database, host)
		result <- err
	}()
	t.Cleanup(func() {
		releaseDeployRun()
		releaseRestartRun()
		<-done
	})
	assertLocked := func(phase string) {
		t.Helper()
		lock, err := agentdeploy.AcquireDeploymentLock(host)
		if lock != nil {
			_ = lock.Close()
		}
		if !errors.Is(err, agentdeploy.ErrDeploymentInProgress) {
			t.Fatalf("deployment lock not held during %s: %v", phase, err)
		}
	}
	select {
	case <-deployEntered:
		assertLocked("build/install")
	case err := <-result:
		t.Fatalf("deployment returned before build block: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("deployment did not enter build")
	}
	releaseDeployRun()
	select {
	case <-restartEntered:
		assertLocked("runner restart")
	case err := <-result:
		t.Fatalf("deployment returned before restart block: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("deployment did not enter runner restart")
	}
	releaseRestartRun()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestAutomaticEnsureStartsStoppedLoadedLaunchAgent(t *testing.T) {
	originals := struct {
		find    func(string) *inventory.HostSpec
		deploy  func(string, inventory.HostSpec, agentdeploy.EnsureAgentOptions) (bool, error)
		load    func() (*config.Config, error)
		webhook func() (string, error)
		notify  func(string, string)
		env     func() string
		check   func(string, *inventory.HostSpec) (queuerunner.SupervisorCheck, error)
		alive   func(string) (bool, error)
		start   func(string, string, string, string, time.Duration, queuerunner.SupervisorCheck, bool) (bool, error)
	}{findHostSpecFunc, ensureAgentUpToDateFunc, loadConfigFunc, getSlackWebhookFunc, deployNotifyScriptFunc, buildRunnerEnvPrefixFunc, checkQueueRunnerSupervisorFunc, runnerProcessAliveFunc, ensureRunnerStartedFunc}
	t.Cleanup(func() {
		findHostSpecFunc, ensureAgentUpToDateFunc, loadConfigFunc = originals.find, originals.deploy, originals.load
		getSlackWebhookFunc, deployNotifyScriptFunc, buildRunnerEnvPrefixFunc = originals.webhook, originals.notify, originals.env
		checkQueueRunnerSupervisorFunc, runnerProcessAliveFunc, ensureRunnerStartedFunc = originals.check, originals.alive, originals.start
	})
	findHostSpecFunc = func(host string) *inventory.HostSpec {
		return &inventory.HostSpec{Name: host, OS: "darwin", Arch: "arm64"}
	}
	ensureAgentUpToDateFunc = func(string, inventory.HostSpec, agentdeploy.EnsureAgentOptions) (bool, error) { return false, nil }
	loadConfigFunc = func() (*config.Config, error) { return &config.Config{}, nil }
	getSlackWebhookFunc = func() (string, error) { return "", nil }
	deployNotifyScriptFunc = func(string, string) {}
	buildRunnerEnvPrefixFunc = func() string { return "" }
	checkQueueRunnerSupervisorFunc = func(string, *inventory.HostSpec) (queuerunner.SupervisorCheck, error) {
		return queuerunner.SupervisorCheck{Supported: true, Loaded: true, State: "loaded-outdated"}, nil
	}
	processChecks := 0
	runnerProcessAliveFunc = func(string) (bool, error) { processChecks++; return false, nil }
	starts := 0
	ensureRunnerStartedFunc = func(_ string, _, _, _ string, _ time.Duration, check queuerunner.SupervisorCheck, alive bool) (bool, error) {
		starts++
		if !check.Loaded || alive {
			t.Fatalf("start check=%+v alive=%v", check, alive)
		}
		return true, nil
	}
	started, err := EnsureQueueRunnerStartedWithDatabase(nil, "studio")
	if err != nil {
		t.Fatal(err)
	}
	if !started || starts != 1 || processChecks != 1 {
		t.Fatalf("started=%v starts=%d process checks=%d, want true/1/1", started, starts, processChecks)
	}
}

func TestAutomaticEnsureUnknownSupervisorSkipsTmuxWhenRunnerAlive(t *testing.T) {
	originals := struct {
		find    func(string) *inventory.HostSpec
		deploy  func(string, inventory.HostSpec, agentdeploy.EnsureAgentOptions) (bool, error)
		load    func() (*config.Config, error)
		webhook func() (string, error)
		notify  func(string, string)
		env     func() string
		check   func(string, *inventory.HostSpec) (queuerunner.SupervisorCheck, error)
		alive   func(string) (bool, error)
		start   func(string, string, string, string, time.Duration, queuerunner.SupervisorCheck, bool) (bool, error)
	}{findHostSpecFunc, ensureAgentUpToDateFunc, loadConfigFunc, getSlackWebhookFunc, deployNotifyScriptFunc, buildRunnerEnvPrefixFunc, checkQueueRunnerSupervisorFunc, runnerProcessAliveFunc, ensureRunnerStartedFunc}
	t.Cleanup(func() {
		findHostSpecFunc, ensureAgentUpToDateFunc, loadConfigFunc = originals.find, originals.deploy, originals.load
		getSlackWebhookFunc, deployNotifyScriptFunc, buildRunnerEnvPrefixFunc = originals.webhook, originals.notify, originals.env
		checkQueueRunnerSupervisorFunc, runnerProcessAliveFunc, ensureRunnerStartedFunc = originals.check, originals.alive, originals.start
	})
	findHostSpecFunc = func(host string) *inventory.HostSpec {
		return &inventory.HostSpec{Name: host, OS: "darwin", Arch: "arm64"}
	}
	ensureAgentUpToDateFunc = func(string, inventory.HostSpec, agentdeploy.EnsureAgentOptions) (bool, error) { return false, nil }
	loadConfigFunc = func() (*config.Config, error) { return &config.Config{}, nil }
	getSlackWebhookFunc = func() (string, error) { return "", nil }
	deployNotifyScriptFunc = func(string, string) {}
	buildRunnerEnvPrefixFunc = func() string { return "" }
	checkQueueRunnerSupervisorFunc = func(string, *inventory.HostSpec) (queuerunner.SupervisorCheck, error) {
		return queuerunner.SupervisorCheck{Supported: true, State: "unknown"}, nil
	}
	aliveChecks := 0
	runnerProcessAliveFunc = func(string) (bool, error) { aliveChecks++; return true, nil }
	starts := 0
	ensureRunnerStartedFunc = func(string, string, string, string, time.Duration, queuerunner.SupervisorCheck, bool) (bool, error) {
		starts++
		return true, nil
	}
	started, err := EnsureQueueRunnerStartedWithDatabase(nil, "studio")
	if err != nil {
		t.Fatal(err)
	}
	if started || starts != 0 || aliveChecks != 1 {
		t.Fatalf("started=%v tmux starts=%d liveness checks=%d, want false/0/1", started, starts, aliveChecks)
	}
}

// A loaded LaunchAgent between runs shows no runner process. Without a probe
// answer, starting tmux would take the queue lock from it, so nothing starts.
func TestAutomaticEnsureUnknownSupervisorStartsNoTmuxWithoutRunner(t *testing.T) {
	originals := struct {
		find    func(string) *inventory.HostSpec
		deploy  func(string, inventory.HostSpec, agentdeploy.EnsureAgentOptions) (bool, error)
		load    func() (*config.Config, error)
		webhook func() (string, error)
		notify  func(string, string)
		env     func() string
		check   func(string, *inventory.HostSpec) (queuerunner.SupervisorCheck, error)
		alive   func(string) (bool, error)
		start   func(string, string, string, string, time.Duration, queuerunner.SupervisorCheck, bool) (bool, error)
	}{findHostSpecFunc, ensureAgentUpToDateFunc, loadConfigFunc, getSlackWebhookFunc, deployNotifyScriptFunc, buildRunnerEnvPrefixFunc, checkQueueRunnerSupervisorFunc, runnerProcessAliveFunc, ensureRunnerStartedFunc}
	t.Cleanup(func() {
		findHostSpecFunc, ensureAgentUpToDateFunc, loadConfigFunc = originals.find, originals.deploy, originals.load
		getSlackWebhookFunc, deployNotifyScriptFunc, buildRunnerEnvPrefixFunc = originals.webhook, originals.notify, originals.env
		checkQueueRunnerSupervisorFunc, runnerProcessAliveFunc, ensureRunnerStartedFunc = originals.check, originals.alive, originals.start
	})
	findHostSpecFunc = func(host string) *inventory.HostSpec {
		return &inventory.HostSpec{Name: host, OS: "darwin", Arch: "arm64"}
	}
	ensureAgentUpToDateFunc = func(string, inventory.HostSpec, agentdeploy.EnsureAgentOptions) (bool, error) { return false, nil }
	loadConfigFunc = func() (*config.Config, error) { return &config.Config{}, nil }
	getSlackWebhookFunc = func() (string, error) { return "", nil }
	deployNotifyScriptFunc = func(string, string) {}
	buildRunnerEnvPrefixFunc = func() string { return "" }
	checkQueueRunnerSupervisorFunc = func(string, *inventory.HostSpec) (queuerunner.SupervisorCheck, error) {
		return queuerunner.SupervisorCheck{}, errors.New("detect remote operating system: ssh timeout")
	}
	runnerProcessAliveFunc = func(string) (bool, error) { return false, nil }
	starts := 0
	ensureRunnerStartedFunc = func(string, string, string, string, time.Duration, queuerunner.SupervisorCheck, bool) (bool, error) {
		starts++
		return true, nil
	}
	started, err := EnsureQueueRunnerStartedWithDatabase(nil, "studio")
	if err == nil || !strings.Contains(err.Error(), "not starting tmux") {
		t.Fatalf("err = %v, want refusal while LaunchAgent status is unknown", err)
	}
	if started || starts != 0 {
		t.Fatalf("started=%v tmux starts=%d, want no start", started, starts)
	}
	// A probe that answered "unknown" reaches the shared start gate, which
	// refuses tmux on a supported host without a runner.
	if _, err := queuerunner.EnsureRunnerStartedWithSupervisorCheck("fake-host", "true", queuerunner.SupervisorCheck{Supported: true, State: "unknown"}, false); err == nil || !strings.Contains(err.Error(), "not starting tmux") {
		t.Fatalf("start gate err = %v, want refusal for unknown LaunchAgent status", err)
	}
}

func TestEnsureQueueRunnerSupervisorDecisionPaths(t *testing.T) {
	oldEnsure, oldFallback := ensureQueueRunnerSupervisorFunc, ensureQueueRunnerFallbackFunc
	t.Cleanup(func() { ensureQueueRunnerSupervisorFunc, ensureQueueRunnerFallbackFunc = oldEnsure, oldFallback })
	calls := 0
	ensureQueueRunnerSupervisorFunc = func(_ string, check queuerunner.SupervisorCheck, tmux bool) (queuerunner.SupervisorCheck, error) {
		calls++
		if check.State == "loaded-outdated" && check.Loaded != true {
			t.Fatal("outdated service must be loaded")
		}
		return queuerunner.SupervisorCheck{Supported: true, Loaded: true, Current: true, User: "agent", State: "loaded-current"}, nil
	}
	ensureQueueRunnerFallbackFunc = func(string, *inventory.HostSpec, queuerunner.SupervisorCheck) (bool, error) { return false, nil }

	fresh, fallback, err := EnsureQueueRunnerSupervisor("studio", nil, queuerunner.SupervisorCheck{Supported: true, State: "not-installed"}, false)
	if err != nil || fallback || fresh.State != "loaded-current" || calls != 1 {
		t.Fatalf("fresh = %+v fallback=%v calls=%d err=%v", fresh, fallback, calls, err)
	}

	calls = 0
	outdated := queuerunner.SupervisorCheck{Supported: true, Loaded: true, State: "loaded-outdated"}
	_, _, err = EnsureQueueRunnerSupervisor("studio", nil, outdated, false)
	if err != nil || calls != 1 {
		t.Fatalf("active outdated refresh calls=%d err=%v; want refresh without an idle gate", calls, err)
	}

	calls = 0
	notInstalled := queuerunner.SupervisorCheck{Supported: true, State: "not-installed"}
	_, _, err = EnsureQueueRunnerSupervisor("studio", nil, notInstalled, true)
	if err != nil || calls != 1 {
		t.Fatalf("active tmux handover calls=%d err=%v; want handover without an idle gate", calls, err)
	}
	if !SupervisorChangeStopsRunner(outdated, false) || !SupervisorChangeStopsRunner(notInstalled, true) {
		t.Fatal("supervisor stop detection missed outdated refresh or tmux migration")
	}
}

func TestEnsureQueueRunnerSupervisorNoGUIKeepsTmux(t *testing.T) {
	oldEnsure, oldFallback := ensureQueueRunnerSupervisorFunc, ensureQueueRunnerFallbackFunc
	t.Cleanup(func() { ensureQueueRunnerSupervisorFunc, ensureQueueRunnerFallbackFunc = oldEnsure, oldFallback })
	ensureQueueRunnerSupervisorFunc = func(_ string, check queuerunner.SupervisorCheck, tmux bool) (queuerunner.SupervisorCheck, error) {
		if !tmux {
			t.Fatal("existing tmux runner should be handed over before bootstrap")
		}
		return queuerunner.SupervisorCheck{Supported: true, User: "agent", State: db.HostQueueSupervisorNeedsGUI}, nil
	}
	ensureQueueRunnerFallbackFunc = func(host string, spec *inventory.HostSpec, check queuerunner.SupervisorCheck) (bool, error) {
		if check.State != db.HostQueueSupervisorNeedsGUI || check.User != "agent" {
			t.Fatalf("fallback check=%+v", check)
		}
		return true, nil
	}
	check, started, err := EnsureQueueRunnerSupervisor("studio", nil, queuerunner.SupervisorCheck{Supported: true, User: "agent", State: "not-installed"}, true)
	if err != nil || !started || check.State != db.HostQueueSupervisorNeedsGUI {
		t.Fatalf("check=%+v started=%v err=%v", check, started, err)
	}
}

// A refresh that fails after bootout or handover can leave no runner at all.
// The failure path restarts the loaded service or falls back to tmux, and
// starts nothing when liveness is unknown.
func TestEnsureQueueRunnerSupervisorRestoresRunnerAfterFailedChange(t *testing.T) {
	oldEnsure, oldFallback, oldKick := ensureQueueRunnerSupervisorFunc, ensureQueueRunnerFallbackFunc, kickstartQueueRunnerSupervisorFunc
	oldAlive, oldCheck := runnerProcessAliveFunc, checkQueueRunnerSupervisorFunc
	t.Cleanup(func() {
		ensureQueueRunnerSupervisorFunc, ensureQueueRunnerFallbackFunc, kickstartQueueRunnerSupervisorFunc = oldEnsure, oldFallback, oldKick
		runnerProcessAliveFunc, checkQueueRunnerSupervisorFunc = oldAlive, oldCheck
	})
	changeErr := errors.New("load queue runner LaunchAgent: bootstrap failed")
	ensureQueueRunnerSupervisorFunc = func(string, queuerunner.SupervisorCheck, bool) (queuerunner.SupervisorCheck, error) {
		return queuerunner.SupervisorCheck{}, changeErr
	}
	outdated := queuerunner.SupervisorCheck{Supported: true, Loaded: true, State: "loaded-outdated"}

	for _, tc := range []struct {
		name                  string
		alive                 bool
		aliveErr              error
		current               queuerunner.SupervisorCheck
		wantKick, wantTmux    int
		wantStarted, wantNote bool
	}{
		{name: "runner still alive", alive: true},
		{name: "liveness unknown", aliveErr: errors.New("ssh timeout")},
		{name: "service still loaded", current: queuerunner.SupervisorCheck{Supported: true, Loaded: true, State: "loaded-outdated"}, wantKick: 1, wantStarted: true, wantNote: true},
		{name: "service booted out", current: queuerunner.SupervisorCheck{Supported: true, State: "not-loaded"}, wantTmux: 1, wantStarted: true, wantNote: true},
		{name: "supervisor unknown", current: queuerunner.SupervisorCheck{Supported: true, State: string(db.HostQueueSupervisorUnknown)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kicks, tmuxStarts := 0, 0
			runnerProcessAliveFunc = func(string) (bool, error) { return tc.alive, tc.aliveErr }
			checkQueueRunnerSupervisorFunc = func(string, *inventory.HostSpec) (queuerunner.SupervisorCheck, error) { return tc.current, nil }
			kickstartQueueRunnerSupervisorFunc = func(string, queuerunner.SupervisorCheck) (bool, error) { kicks++; return true, nil }
			ensureQueueRunnerFallbackFunc = func(string, *inventory.HostSpec, queuerunner.SupervisorCheck) (bool, error) {
				tmuxStarts++
				return true, nil
			}
			_, started, err := EnsureQueueRunnerSupervisor("studio", nil, outdated, false)
			if !errors.Is(err, changeErr) {
				t.Fatalf("err = %v; the failed change must still be reported", err)
			}
			if kicks != tc.wantKick || tmuxStarts != tc.wantTmux || started != tc.wantStarted {
				t.Fatalf("kickstarts=%d tmux=%d started=%v; want %d/%d/%v", kicks, tmuxStarts, started, tc.wantKick, tc.wantTmux, tc.wantStarted)
			}
			if got := strings.Contains(err.Error(), "replacement queue runner was started"); got != tc.wantNote {
				t.Fatalf("err = %v; replacement note=%v want %v", err, got, tc.wantNote)
			}
		})
	}
}
