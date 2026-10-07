package hostsync

import (
	"errors"
	"os"
	"testing"
	"time"

	"github.com/osteele/weft/internal/agentdeploy"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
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
	getSlackWebhookFunc = func() string { return "" }
	deployNotifyScriptFunc = func(host, webhook string) {}
	buildRunnerEnvPrefixFunc = func() string { return "" }
	ensureRunnerStartedFunc = func(host, envPrefix, r2Bucket, r2QueueHost string, setupTimeout time.Duration) (bool, error) {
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
	getSlackWebhookFunc = func() string { return "" }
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

	ensureRunnerStartedFunc = func(host, envPrefix, r2Bucket, r2QueueHost string, setupTimeout time.Duration) (bool, error) {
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
	getSlackWebhookFunc = func() string { return "https://hooks.example/test" }
	deployNotifyScriptFunc = func(host, webhook string) {}
	buildRunnerEnvPrefixFunc = func() string { return "NOTIFY_MODE=1 " }
	ensureRunnerStartedFunc = func(host, envPrefix, r2Bucket, r2QueueHost string, setupTimeout time.Duration) (bool, error) {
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
	getSlackWebhookFunc = func() string { return "" }
	deployNotifyScriptFunc = func(string, string) {}
	buildRunnerEnvPrefixFunc = func() string { return "" }
	ensureRunnerStartedFunc = func(string, string, string, string, time.Duration) (bool, error) {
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

	const (
		host    = "host-alpha"
		version = "verified123456"
	)
	findHostSpecFunc = func(name string) *inventory.HostSpec {
		return &inventory.HostSpec{Name: name, OS: "linux", Arch: "amd64"}
	}
	ensureAgentUpToDateFunc = func(_ string, _ inventory.HostSpec, opts agentdeploy.EnsureAgentOptions) (bool, error) {
		if opts.OnVerified == nil {
			t.Fatal("OnVerified callback was not configured")
		}
		opts.OnVerified(version)
		return false, nil
	}
	loadConfigFunc = func() (*config.Config, error) { return &config.Config{}, nil }
	getSlackWebhookFunc = func() string { return "" }
	deployNotifyScriptFunc = func(host, webhook string) {}
	buildRunnerEnvPrefixFunc = func() string { return "" }
	ensureRunnerStartedFunc = func(host, envPrefix, r2Bucket, r2QueueHost string, setupTimeout time.Duration) (bool, error) {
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

func TestEnsureQueueRunnerStartedWithDatabaseRecordsVerifiedAgent(t *testing.T) {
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
	getSlackWebhookFunc = func() string { return "" }
	deployNotifyScriptFunc = func(host, webhook string) {}
	buildRunnerEnvPrefixFunc = func() string { return "" }
	ensureRunnerStartedFunc = func(host, envPrefix, r2Bucket, r2QueueHost string, setupTimeout time.Duration) (bool, error) {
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
