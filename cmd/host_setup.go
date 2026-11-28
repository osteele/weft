package cmd

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/osteele/weft/internal/agentdeploy"
	"github.com/osteele/weft/internal/agentenv"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/hostinfo"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/queuerunner"
	"github.com/osteele/weft/internal/slack"
	"github.com/osteele/weft/internal/ssh"
	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
)

var hostSetupNoRunner bool
var hostSetupSkipPrereqs bool

var hostSetupCmd = &cobra.Command{
	Use:   "setup <hostname>",
	Short: "Set up a host for use with weft",
	Long: `Perform full host setup: install prerequisites, discover hardware,
deploy the weft CLI and agent binary, configure rclone, deploy Slack
notifications, and start the queue runner.

Prerequisites include tmux, jq, rsync, rclone, curl, uv, and a Go toolchain
for hosts that build weft components natively.

Each step is best-effort — failures are warned about but don't stop
subsequent steps (except SSH connectivity which fails fast).

Example:
  weft host setup cool30
  weft host setup cool30 --no-runner
  weft host setup cool30 --skip-prerequisites`,
	Args: usageArgs(cobra.ExactArgs(1)),
	RunE: runHostSetup,
}

func init() {
	hostSetupCmd.Flags().BoolVar(&hostSetupNoRunner, "no-runner", false, "Skip starting the queue runner")
	hostSetupCmd.Flags().BoolVar(&hostSetupSkipPrereqs, "skip-prerequisites", false, "Skip system package installation")
}

func runHostSetup(cmd *cobra.Command, args []string) error {
	host := args[0]

	if isInstanceIDArg(host) {
		return fmt.Errorf("weft host setup is for on-prem inventory hosts. Cloud instances are provisioned by 'weft start instance' (see 'weft instance --help')")
	}

	// Count total steps (adjust for skipped steps).
	totalSteps := 7
	if hostSetupSkipPrereqs {
		totalSteps--
	}
	if hostSetupNoRunner {
		totalSteps--
	}

	step := 0
	nextStep := func() int {
		step++
		return step
	}

	fmt.Fprintf(os.Stderr, "Setting up %s...\n\n", host)

	// Step 1: Install prerequisites (unless --skip-prerequisites)
	if !hostSetupSkipPrereqs {
		fmt.Fprintf(os.Stderr, "  [%d/%d] Installing prerequisites...", nextStep(), totalSteps)
		installed, err := installPrerequisites(host)
		if err != nil {
			fmt.Fprintf(os.Stderr, " warning: %v\n", err)
		} else if len(installed) > 0 {
			fmt.Fprintf(os.Stderr, " installed %s\n", strings.Join(installed, " "))
		} else {
			fmt.Fprintf(os.Stderr, " all present\n")
		}
	}

	// Step 2: Discover host hardware → write YAML
	fmt.Fprintf(os.Stderr, "  [%d/%d] Discovering hardware...", nextStep(), totalSteps)
	spec, yamlPath, err := discoverHost(host)
	if err != nil {
		fmt.Fprintf(os.Stderr, " FAILED\n")
		return fmt.Errorf("discover host: %w", err)
	}
	fmt.Fprintf(os.Stderr, " %s\n", formatDiscoverySummary(spec))
	fmt.Fprintf(os.Stderr, "        Wrote %s\n", yamlPath)

	deployLock, err := agentdeploy.AcquireDeploymentLock(host)
	if err != nil {
		return err
	}
	defer deployLock.Close()

	// Step 3: Deploy the full CLI. This is independent of the prerequisite
	// step: --skip-prerequisites skips system packages, not the executable an
	// edge needs to mint its private key.
	fmt.Fprintf(os.Stderr, "  [%d/%d] Deploying weft CLI...", nextStep(), totalSteps)
	cliDeployed, cliErr := agentdeploy.EnsureCLIOnHost(host, spec)
	switch {
	case cliErr != nil:
		fmt.Fprintf(os.Stderr, " warning: %v\n", cliErr)
	case cliDeployed:
		fmt.Fprintf(os.Stderr, " deployed\n")
	default:
		fmt.Fprintf(os.Stderr, " up to date\n")
	}

	// Step 4: Deploy agent binary
	fmt.Fprintf(os.Stderr, "  [%d/%d] Deploying agent...", nextStep(), totalSteps)
	agentOpts := agentdeploy.EnsureAgentOptions{Output: os.Stderr}
	var agentDatabase *sql.DB
	var agentTargetVersion string
	var agentExpected *db.HostAgentState
	var agentErr error
	if database, dbErr := db.Open(); dbErr == nil {
		agentDatabase = database
		defer agentDatabase.Close()
		agentExpected, agentErr = db.GetHostAgentState(cmd.Context(), agentDatabase, host)
		if agentErr != nil {
			agentErr = fmt.Errorf("read agent deployment state: %w", agentErr)
		}
		agentOpts.OnDesiredVersion = func(version string) {
			agentTargetVersion = version
		}
		agentOpts.OnVerified = func(version string) {
			if err := db.RecordHostAgentDeployment(agentDatabase, host, version, time.Now()); err != nil {
				fmt.Fprintf(os.Stderr, " warning: failed to cache verified agent: %v;", err)
			}
		}
	} else {
		agentErr = fmt.Errorf("open agent deployment database: %w", dbErr)
	}
	deployed := false
	if agentErr == nil {
		deployed, agentErr = agentdeploy.EnsureAgentUpToDateWithOptions(host, spec, agentOpts)
		if agentErr != nil {
			recordAgentDeployFailure(agentDatabase, host, agentTargetVersion, agentErr)
		}
	}
	agentReady := agentErr == nil
	if agentErr != nil {
		if errors.Is(agentErr, agentdeploy.ErrAgentNotAvailable) {
			fmt.Fprintf(os.Stderr, " skipped (no agent builder succeeded)\n")
		} else {
			fmt.Fprintf(os.Stderr, " warning: %v\n", agentErr)
		}
	} else if deployed {
		if agentTargetVersion != "" {
			fmt.Fprintf(os.Stderr, " deployed (version %s)\n", agentTargetVersion)
		} else {
			fmt.Fprintf(os.Stderr, " deployed\n")
		}
	} else {
		fmt.Fprintf(os.Stderr, " up to date\n")
	}

	// Step 5: Deploy rclone config (if R2 configured)
	fmt.Fprintf(os.Stderr, "  [%d/%d] Deploying rclone config...", nextStep(), totalSteps)
	var r2Bucket, r2QueueHost string
	if cfg, cfgErr := config.Load(); cfgErr == nil && cfg.R2Settings().Bucket != "" {
		r2Bucket = cfg.R2Settings().Bucket
		if cfg.HostQueueTransport(host) == "r2_pull" {
			r2QueueHost = host
		}
		r2Cfg, err := cfg.R2Settings().ToCloudR2Config()
		if err != nil {
			return fmt.Errorf("deploy rclone config: %w", err)
		}
		if rcloneErr := agentdeploy.EnsureRcloneConfig(host, r2Cfg); rcloneErr != nil {
			fmt.Fprintf(os.Stderr, " warning: %v\n", rcloneErr)
		} else {
			fmt.Fprintf(os.Stderr, " ok\n")
		}
	} else {
		fmt.Fprintf(os.Stderr, " skipped (no R2 config)\n")
	}

	// Step 6: Deploy Slack notify script
	fmt.Fprintf(os.Stderr, "  [%d/%d] Deploying Slack notifications...", nextStep(), totalSteps)
	slackWebhook, err := slack.GetWebhook()
	if err != nil {
		return fmt.Errorf("deploy Slack notifications: %w", err)
	}
	slack.DeployNotifyScript(host, slackWebhook)
	if slackWebhook != "" {
		fmt.Fprintf(os.Stderr, " ok\n")
	} else {
		fmt.Fprintf(os.Stderr, " skipped (no webhook)\n")
	}

	// Step 7: Start queue runner (unless --no-runner)
	if !hostSetupNoRunner {
		fmt.Fprintf(os.Stderr, "  [%d/%d] Starting queue runner...", nextStep(), totalSteps)
		if !agentReady {
			fmt.Fprintf(os.Stderr, " skipped (agent unavailable)\n")
		} else {
			envVars := slack.BuildRunnerEnvPrefix()
			envVars += spec.BenchmarkEnvPrefix()
			runner := queuerunner.NewRunner(host)
			started, runnerErr := runner.EnsureStartedForHost(envVars, r2Bucket, r2QueueHost, spec.SetupTimeoutDuration())
			if runnerErr == nil {
				runnerErr = finishAgentDeployRecovery(agentDatabase, host, agentTargetVersion, agentExpected, deployed, started, runner.SendRestartSignal)
			} else {
				recordAgentDeployFailure(agentDatabase, host, agentTargetVersion, runnerErr)
			}
			if runnerErr != nil {
				fmt.Fprintf(os.Stderr, " warning: %v\n", runnerErr)
			} else if started {
				fmt.Fprintf(os.Stderr, " started\n")
			} else if deployed || agentExpected != nil && agentExpected.DeployLastError != "" {
				fmt.Fprintf(os.Stderr, " restart signaled\n")
			} else {
				fmt.Fprintf(os.Stderr, " already running\n")
			}
		}
	}

	fmt.Fprintf(os.Stderr, "\nSetup complete. Host %s is ready.\n", host)
	return nil
}

// installPrerequisites checks for required CLI tools and installs missing ones.
// Returns the list of packages that were installed.
func installPrerequisites(host string) ([]string, error) {
	// Probe for missing commands and detect package manager in a single SSH call
	probeCmd := agentenv.ShellPrefix(`echo "---MISSING---"
for cmd in tmux jq rsync curl unzip; do command -v "$cmd" >/dev/null 2>&1 || echo "$cmd"; done
echo "---PKGMGR---"
command -v apt-get >/dev/null 2>&1 && echo apt-get || (command -v brew >/dev/null 2>&1 && echo brew || echo none)`)
	stdout, _, err := ssh.Run(host, probeCmd)
	if err != nil {
		return nil, fmt.Errorf("probe commands: %w", err)
	}

	// Parse the combined output
	missingSection, pkgMgrSection := "", ""
	if idx := strings.Index(stdout, "---PKGMGR---"); idx >= 0 {
		missingSection = stdout[strings.Index(stdout, "---MISSING---")+len("---MISSING---") : idx]
		pkgMgrSection = stdout[idx+len("---PKGMGR---"):]
	}

	missing := parseLines(missingSection)

	installed := append([]string(nil), missing...)
	if len(missing) > 0 {
		pkgMgr := strings.TrimSpace(pkgMgrSection)
		if pkgMgr == "none" || pkgMgr == "" {
			return nil, fmt.Errorf("cannot install %s: no package manager found", strings.Join(missing, ", "))
		}

		var installCmd string
		switch pkgMgr {
		case "apt-get":
			installCmd = agentenv.ShellPrefix(fmt.Sprintf("sudo apt-get install -y %s", strings.Join(missing, " ")))
		case "brew":
			installCmd = agentenv.ShellPrefix(fmt.Sprintf("brew install %s", strings.Join(missing, " ")))
		default:
			return nil, fmt.Errorf("unsupported package manager %q for installing %s", pkgMgr, strings.Join(missing, ", "))
		}

		if _, stderr, err := ssh.Run(host, installCmd); err != nil {
			return nil, fmt.Errorf("install failed: %w\n%s", err, stderr)
		}
	}

	rcloneInstalled, err := ensureRcloneOnHost(host)
	if err != nil {
		return installed, err
	}
	if rcloneInstalled {
		installed = append(installed, "rclone")
	}

	uvInstalled, err := ensureUVOnHost(host)
	if err != nil {
		return installed, err
	}
	if uvInstalled {
		installed = append(installed, "uv")
	}

	return installed, nil
}

func ensureRcloneOnHost(host string) (bool, error) {
	checkCmd := agentenv.ShellPrefix(`command -v rclone || true`)
	stdout, _, err := ssh.Run(host, checkCmd)
	if err != nil {
		return false, fmt.Errorf("probe rclone: %w", err)
	}
	if strings.TrimSpace(stdout) != "" {
		return false, nil
	}

	installCmd := agentenv.ShellPrefix(`set -e
os="$(uname -s | tr '[:upper:]' '[:lower:]')"
arch="$(uname -m)"
case "$os" in
  darwin) os="osx" ;;
  linux) os="linux" ;;
  *) echo "unsupported OS for user-local rclone install: $os" >&2; exit 1 ;;
esac
case "$arch" in
  arm64|aarch64) arch="arm64" ;;
  x86_64|amd64) arch="amd64" ;;
  *) echo "unsupported architecture for user-local rclone install: $arch" >&2; exit 1 ;;
esac
command -v curl >/dev/null 2>&1 || { echo "curl is required to install rclone" >&2; exit 1; }
command -v unzip >/dev/null 2>&1 || { echo "unzip is required to install rclone" >&2; exit 1; }
tmp="$(mktemp -d "${TMPDIR:-/tmp}/weft-rclone.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT
zip="$tmp/rclone.zip"
curl --connect-timeout 10 --max-time 120 --retry 3 --retry-delay 2 -fsSL "https://downloads.rclone.org/rclone-current-${os}-${arch}.zip" -o "$zip"
unzip -q "$zip" -d "$tmp"
mkdir -p "$HOME/.local/bin"
cp "$tmp"/rclone-*/rclone "$HOME/.local/bin/rclone"
chmod +x "$HOME/.local/bin/rclone"
"$HOME/.local/bin/rclone" version >/dev/null`)
	if _, stderr, err := ssh.Run(host, installCmd); err != nil {
		return false, fmt.Errorf("install rclone: %w\n%s", err, stderr)
	}
	return true, nil
}

func ensureUVOnHost(host string) (bool, error) {
	checkCmd := agentenv.ShellPrefix(`if command -v uv >/dev/null 2>&1; then command -v uv; elif [ -x "$HOME/.local/bin/uv" ]; then echo "$HOME/.local/bin/uv"; fi`)
	stdout, _, err := ssh.Run(host, checkCmd)
	if err != nil {
		return false, fmt.Errorf("probe uv: %w", err)
	}
	if strings.TrimSpace(stdout) != "" {
		return false, nil
	}

	installCmd := agentenv.ShellPrefix(`curl -LsSf https://astral.sh/uv/install.sh | sh`)
	if _, stderr, err := ssh.Run(host, installCmd); err != nil {
		return false, fmt.Errorf("install uv: %w\n%s", err, stderr)
	}
	return true, nil
}

// discoverHost probes a host via SSH and writes its inventory YAML file,
// retaining enrollment and operator-maintained fields from an existing file.
// Returns the persisted HostSpec and the path to the written YAML file.
func discoverHost(host string) (inventory.HostSpec, string, error) {
	stdout, stderr, err := ssh.Run(host, hostinfo.HostInfoCommand)
	if err != nil {
		return inventory.HostSpec{}, "", fmt.Errorf("SSH to %s: %w\n%s", host, err, stderr)
	}

	info := hostinfo.ParseHostInfo(stdout)

	// Detect HF cache directory
	hfCacheDir := ""
	if hfOut, _, hfErr := ssh.Run(host, inventory.DetectHFCacheDirCommand()); hfErr == nil {
		hfCacheDir = hfOut
	} else {
		fmt.Fprintf(os.Stderr, "Warning: could not detect HF cache dir on %s: %v\n", host, hfErr)
	}

	spec := inventory.HostSpecFromHostInfo(host, info, hfCacheDir)

	// Discovery refreshes measured hardware. Enrollment (capabilities,
	// agent_concurrency) and operator-maintained fields that discovery does
	// not probe stay owned by the existing inventory file. A prior file that
	// cannot be read or parsed is reported rather than replaced as if absent.
	hostsDir := inventory.HostsDir()
	outPath := filepath.Join(hostsDir, host+".yaml")
	previous, err := os.ReadFile(outPath)
	if err == nil {
		var enrolled inventory.HostSpec
		if unmarshalErr := yaml.Unmarshal(previous, &enrolled); unmarshalErr != nil {
			return inventory.HostSpec{}, "", fmt.Errorf("parse existing inventory %s: %w", outPath, unmarshalErr)
		}
		spec.Capabilities = enrolled.Capabilities
		spec.AgentConcurrency = enrolled.AgentConcurrency
		spec.NetworkBW = enrolled.NetworkBW
		spec.SetupTimeout = enrolled.SetupTimeout
		spec.Benchmark = enrolled.Benchmark
		// Performance factors are seeded by discovery and then tuned by hand;
		// an unset (zero) prior factor keeps the freshly seeded value.
		if enrolled.CPUFactor != 0 {
			spec.CPUFactor = enrolled.CPUFactor
		}
		if enrolled.GPUFactor != 0 {
			spec.GPUFactor = enrolled.GPUFactor
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return inventory.HostSpec{}, "", fmt.Errorf("read existing inventory %s: %w", outPath, err)
	}

	// Ensure hosts directory exists
	if err := os.MkdirAll(hostsDir, 0755); err != nil {
		return inventory.HostSpec{}, "", fmt.Errorf("create hosts dir: %w", err)
	}

	// Marshal to YAML
	data, err := yaml.Marshal(spec)
	if err != nil {
		return inventory.HostSpec{}, "", fmt.Errorf("marshal YAML: %w", err)
	}

	header := "# Auto-generated by `weft host discover`. Adjust cpu_factor/gpu_factor manually.\n"
	if err := os.WriteFile(outPath, []byte(header+string(data)), 0644); err != nil {
		return inventory.HostSpec{}, "", fmt.Errorf("write %s: %w", outPath, err)
	}

	return spec, outPath, nil
}

func formatDiscoverySummary(spec inventory.HostSpec) string {
	parts := []string{}
	if len(spec.GPUs) > 0 {
		parts = append(parts, formatGPUSummary(spec.GPUs))
	}
	if spec.Memory != "" {
		parts = append(parts, spec.Memory+" RAM")
	}
	if spec.CPUCores > 0 {
		parts = append(parts, fmt.Sprintf("%d cores", spec.CPUCores))
	}
	if len(parts) == 0 {
		return "ok"
	}
	return strings.Join(parts, ", ")
}

func parseLines(s string) []string {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	var lines []string
	for _, line := range strings.Split(s, "\n") {
		line = strings.TrimSpace(line)
		if line != "" {
			lines = append(lines, line)
		}
	}
	return lines
}
