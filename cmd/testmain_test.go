package cmd

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/ssh"
	srcsync "github.com/osteele/weft/internal/sync"
	"github.com/osteele/weft/internal/telemetryarchive"
	"github.com/spf13/cobra"
)

// pinGoToolchainCaches fixes the Go module and build caches before any test
// moves HOME. A test that sets HOME to a temp dir and then runs the go tool,
// directly or from a goroutine that outlives its test, would otherwise write
// a module cache there: it is read-only, so the temp dir cannot be removed and
// the test fails in cleanup. -modcacherw keeps any module cache that does land
// in a temp dir removable.
func pinGoToolchainCaches() {
	for _, name := range []string{"GOMODCACHE", "GOCACHE"} {
		if os.Getenv(name) != "" {
			continue
		}
		if out, err := exec.Command("go", "env", name).Output(); err == nil {
			if value := strings.TrimSpace(string(out)); value != "" {
				os.Setenv(name, value)
			}
		}
	}
	if flags := os.Getenv("GOFLAGS"); !strings.Contains(flags, "-modcacherw") {
		os.Setenv("GOFLAGS", strings.TrimSpace(flags+" -modcacherw"))
	}
}

func TestMain(m *testing.M) {
	pinGoToolchainCaches()
	dataHome, err := os.MkdirTemp("", "weft-cmd-test-data-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create test data home: %v\n", err)
		os.Exit(1)
	}
	if err := os.Setenv("XDG_DATA_HOME", dataHome); err != nil {
		fmt.Fprintf(os.Stderr, "set test data home: %v\n", err)
		os.Exit(1)
	}
	if err := os.Setenv("XDG_CACHE_HOME", filepath.Join(dataHome, "cache")); err != nil {
		fmt.Fprintf(os.Stderr, "set test cache home: %v\n", err)
		os.Exit(1)
	}
	// The shared issue CLI uses its own override, not XDG_DATA_HOME.
	// ISSUE_LEDGER_DB takes precedence; AGENT_ISSUES_DB is the name an
	// issues binary built before the rename to issue-ledger reads.
	for _, name := range []string{"ISSUE_LEDGER_DB", "AGENT_ISSUES_DB"} {
		if err := os.Setenv(name, filepath.Join(dataHome, "issues.db")); err != nil {
			fmt.Fprintf(os.Stderr, "set test issue ledger: %v\n", err)
			os.Exit(1)
		}
	}
	originalIssuesCLI := runIssuesCLI
	runIssuesCLI = func(args ...string) error {
		panic(fmt.Sprintf("unexpected issues CLI in cmd test; stub runIssuesCLI for %q", args))
	}
	if err := os.Setenv("XDG_STATE_HOME", dataHome); err != nil {
		fmt.Fprintf(os.Stderr, "set test state home: %v\n", err)
		os.Exit(1)
	}
	original := ensurePredictorUsableFunc
	originalLoadConfig := loadPredictorConfig
	ensurePredictorUsableFunc = func(*cobra.Command, *config.Config, string) error {
		return nil
	}
	loadPredictorConfig = func() (*config.Config, error) {
		return nil, nil
	}
	restoreSSH := ssh.SetRunner(func(host, command string) (string, string, error) {
		panic(fmt.Sprintf("unexpected SSH in cmd test; stub ssh.SetRunner for host %q command %q", host, command))
	})
	restoreSourceSync := srcsync.SetSyncFunc(func(host, localDir, remoteDir string, _ []string) error {
		panic(fmt.Sprintf("unexpected source sync in cmd test; stub srcsync.SetSyncFunc for %s:%s from %s", host, remoteDir, localDir))
	})
	originalTelemetryStore := openTelemetryObjectStore
	openTelemetryObjectStore = func() (telemetryarchive.ObjectStore, error) {
		return nil, fmt.Errorf("unexpected R2 in cmd test; stub openTelemetryObjectStore")
	}
	originalEnsureDaemon := ensureDaemonStartedFunc
	ensureDaemonStartedFunc = func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
		panic("unexpected daemon lifecycle in cmd test; stub ensureDaemonStartedFunc")
	}
	// Every daemon start, including paths that bypass ensureDaemonStartedFunc,
	// ends here. Inside a test the real launcher would run this test binary as
	// `daemon run`: a detached copy of the whole suite that starts more copies.
	restoreDaemonStart := daemoncontrol.SetDetachedStarter(func(paths daemoncontrol.Paths) (int, error) {
		panic(fmt.Sprintf("unexpected daemon start in cmd test; stub daemoncontrol.SetDetachedStarter (pid file %s)", paths.PIDFile))
	})
	code := m.Run()
	restoreDaemonStart()
	ensureDaemonStartedFunc = originalEnsureDaemon
	openTelemetryObjectStore = originalTelemetryStore
	restoreSourceSync()
	restoreSSH()
	runIssuesCLI = originalIssuesCLI
	ensurePredictorUsableFunc = original
	loadPredictorConfig = originalLoadConfig
	if err := os.RemoveAll(dataHome); err != nil && code == 0 {
		fmt.Fprintf(os.Stderr, "remove test data home: %v\n", err)
		code = 1
	}
	os.Exit(code)
}
