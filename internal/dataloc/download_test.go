package dataloc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBuildHFDownloadCommand_Model(t *testing.T) {
	cmd, _, err := buildHFDownloadCommand(DataAsset{Kind: AssetHFModel, ID: "meta-llama/Llama-3-8B"}, "main")
	if err != nil {
		t.Fatalf("buildHFDownloadCommand: %v", err)
	}
	if !strings.Contains(cmd, "HF_HUB_CACHE") || !strings.Contains(cmd, "HF_HOME") {
		t.Fatalf("command should resolve HF_HUB_CACHE/HF_HOME: %s", cmd)
	}
	if !strings.Contains(cmd, `if [ -z "${HOME:-}" ]`) {
		t.Fatalf("command should establish HOME before building PATH: %s", cmd)
	}
	if !strings.Contains(cmd, "$HOME/.local/share/mise/shims") {
		t.Fatalf("command should include mise shims in PATH: %s", cmd)
	}
	if !strings.Contains(cmd, "$HOME/.local/share/mise/installs/python/latest/bin") {
		t.Fatalf("command should include mise Python install bin in PATH: %s", cmd)
	}
	if !strings.Contains(cmd, "_hfdl='hf_xet download'") {
		t.Fatalf("command missing hf_xet candidate: %s", cmd)
	}
	if !strings.Contains(cmd, "_hfdl='hf download'") {
		t.Fatalf("command missing hf candidate: %s", cmd)
	}
	if !strings.Contains(cmd, "_hfdl=hf-download") {
		t.Fatalf("command missing hf-download candidate: %s", cmd)
	}
	if !strings.Contains(cmd, "$_hfdl --repo-type model") {
		t.Fatalf("command missing hf cli dispatch: %s", cmd)
	}
	if !strings.Contains(cmd, "snapshot_download") {
		t.Fatalf("command missing python fallback: %s", cmd)
	}
	if !strings.Contains(cmd, "uv tool install 'huggingface-hub[hf_xet]'") {
		t.Fatalf("command missing remote helper bootstrap via uv: %s", cmd)
	}
	if !strings.Contains(cmd, "python3 -m pip install --user --quiet 'huggingface-hub[hf_xet]'") {
		t.Fatalf("command missing remote helper bootstrap via pip: %s", cmd)
	}
	if strings.Count(cmd, "_hfdl='hf download'") < 2 {
		t.Fatalf("command should rediscover hf after helper bootstrap: %s", cmd)
	}
	if !strings.Contains(cmd, "meta-llama/Llama-3-8B") {
		t.Fatalf("command missing repo id: %s", cmd)
	}
	// FR1: skip native-checkpoint dirs for model repos.
	if !strings.Contains(cmd, "--exclude 'original/*'") {
		t.Fatalf("model download missing native-checkpoint exclude: %s", cmd)
	}
	if !strings.Contains(cmd, `ignore_patterns=["original/*"]`) {
		t.Fatalf("model snapshot_download missing ignore_patterns: %s", cmd)
	}
}

func TestBuildHFDownloadCommand_Dataset(t *testing.T) {
	cmd, _, err := buildHFDownloadCommand(DataAsset{Kind: AssetHFDataset, ID: "HuggingFaceFW/fineweb"}, "refs/pr/1")
	if err != nil {
		t.Fatalf("buildHFDownloadCommand: %v", err)
	}
	if !strings.Contains(cmd, "--repo-type dataset") {
		t.Fatalf("command missing dataset repo type: %s", cmd)
	}
	if !strings.Contains(cmd, "refs/pr/1") {
		t.Fatalf("command missing revision: %s", cmd)
	}
	// FR1: datasets keep their full snapshot — no native-checkpoint exclude.
	if strings.Contains(cmd, "original/") {
		t.Fatalf("dataset download should not exclude original/: %s", cmd)
	}
}

func TestBuildHFDownloadCommand_RejectsUnsupportedKinds(t *testing.T) {
	if _, _, err := buildHFDownloadCommand(DataAsset{Kind: AssetCheckpoint, ID: "ckpt"}, "main"); err == nil {
		t.Fatal("expected unsupported asset kind to fail")
	}
}

func TestRunHostCommand_LocalhostUsesLocalRunner(t *testing.T) {
	orig := localCommandRunner
	t.Cleanup(func() { localCommandRunner = orig })

	called := false
	localCommandRunner = func(ctx context.Context, command string) (string, string, error) {
		called = true
		if command != "echo local" {
			t.Fatalf("command = %q, want %q", command, "echo local")
		}
		return "ok", "", nil
	}

	stdout, stderr, err := hostCommandRunner(context.Background(), "localhost", "echo local")
	if err != nil {
		t.Fatalf("hostCommandRunner: %v", err)
	}
	if !called {
		t.Fatal("expected local command runner to be used")
	}
	if stdout != "ok" || stderr != "" {
		t.Fatalf("unexpected outputs stdout=%q stderr=%q", stdout, stderr)
	}
}

// detachedDownloadMock returns a hostCommandRunner that models the spawn/poll
// flow of runDetachedRemoteCommand. The download is reported as having
// finished with exitCode and the given captured stderr on the first poll.
// df queries (from checkHFCacheFreeSpace) are still answered with abundant
// free space.
func detachedDownloadMock(t *testing.T, exitCode int, capturedStderr string) commandRunnerFunc {
	t.Helper()
	// Speed up the polling so tests don't pay 5s per assertion.
	origInterval := detachedPollInterval
	detachedPollInterval = 1 * time.Millisecond
	t.Cleanup(func() { detachedPollInterval = origInterval })
	return func(_ context.Context, _ string, command string) (string, string, error) {
		switch {
		case strings.Contains(command, "df -Pk"):
			return "123456789\n", "", nil
		case strings.Contains(command, "nohup") && strings.Contains(command, "cmd.sh"):
			// Spawn succeeded.
			return "OK\n", "", nil
		case strings.Contains(command, `if [ -f "$D/status" ]`):
			// Poll: report completion with captured stderr.
			return fmt.Sprintf("STATUS=%d\n---STDERR---\n%s", exitCode, capturedStderr), "", nil
		default:
			return "", "", fmt.Errorf("unexpected command in test mock: %s", command)
		}
	}
}

func TestDownloadAssetToHost_RepoNotFoundMessageIsActionable(t *testing.T) {
	origHostRunner := hostCommandRunner
	t.Cleanup(func() { hostCommandRunner = origHostRunner })

	hostCommandRunner = detachedDownloadMock(t, 1,
		"Error: Repository not found.\nCheck the `repo_id` and `repo_type` parameters.\n")

	_, err := DownloadAssetToHost(context.Background(), "cool30", DataAsset{Kind: AssetHFModel, ID: "application/json"}, "main")
	if err == nil {
		t.Fatal("expected error")
	}
	msg := err.Error()
	if !strings.Contains(msg, "Hugging Face model repo \"application/json\" not found") {
		t.Fatalf("unexpected error message: %q", msg)
	}
	if !strings.Contains(msg, "update the job input") {
		t.Fatalf("expected remediation guidance in message: %q", msg)
	}
	if strings.Contains(msg, "repo_id") || strings.Contains(msg, "repo_type") {
		t.Fatalf("message leaked low-level huggingface_hub args: %q", msg)
	}
	if strings.Contains(msg, "\n") {
		t.Fatalf("message contains newlines: %q", msg)
	}
}

func TestDownloadAssetToHost_GenericStderrIsNormalized(t *testing.T) {
	origHostRunner := hostCommandRunner
	t.Cleanup(func() { hostCommandRunner = origHostRunner })

	hostCommandRunner = detachedDownloadMock(t, 1, "first line\nsecond line\n")

	_, err := DownloadAssetToHost(context.Background(), "cool30", DataAsset{Kind: AssetHFModel, ID: "gpt2"}, "main")
	if err == nil {
		t.Fatal("expected error")
	}
	msg := err.Error()
	if !strings.Contains(msg, "first line second line") {
		t.Fatalf("stderr should be normalized to single line: %q", msg)
	}
	if strings.Contains(msg, "\n") {
		t.Fatalf("message contains newlines: %q", msg)
	}
}

func TestDownloadAssetToHost_IncludesStdoutRetryLoop(t *testing.T) {
	origHostRunner := hostCommandRunner
	t.Cleanup(func() { hostCommandRunner = origHostRunner })

	// In real life the hf CLI surfaces "No local file found. Retrying..."
	// on stderr (stdout is /dev/null in buildHFDownloadCommand). The
	// detached runner captures stderr from the remote stderr.log; that's
	// what reaches formatHFDownloadError's stderr argument.
	hostCommandRunner = detachedDownloadMock(t, 1,
		"Fetching 52 files...\nNo local file found. Retrying...\n")

	_, err := DownloadAssetToHost(context.Background(), "cool30", DataAsset{Kind: AssetHFDataset, ID: "DKYoon/SlimPajama-6B"}, "main")
	if err == nil {
		t.Fatal("expected error")
	}
	msg := err.Error()
	if !strings.Contains(msg, "Hugging Face retried missing files") {
		t.Fatalf("expected retry-loop diagnosis, got: %q", msg)
	}
	if !strings.Contains(msg, "No local file found") {
		t.Fatalf("expected stderr to be included, got: %q", msg)
	}
}

func TestDownloadAssetToHost_FinalCacheScanUsesCallerContext(t *testing.T) {
	origHostRunner := hostCommandRunner
	t.Cleanup(func() { hostCommandRunner = origHostRunner })
	origInterval := detachedPollInterval
	detachedPollInterval = 1 * time.Millisecond
	t.Cleanup(func() { detachedPollInterval = origInterval })

	var scanSawDeadline bool
	hostCommandRunner = func(ctx context.Context, _ string, command string) (string, string, error) {
		switch {
		case strings.Contains(command, "df -Pk"):
			return "123456789\n", "", nil
		case strings.Contains(command, "nohup") && strings.Contains(command, "cmd.sh"):
			return "OK\n", "", nil
		case strings.Contains(command, `if [ -f "$D/status" ]`):
			return "STATUS=0\n---STDERR---\n", "", nil
		case strings.Contains(command, "_hf_cache") && strings.Contains(command, "du -sb"):
			if _, ok := ctx.Deadline(); ok {
				scanSawDeadline = true
			}
			return "2048\tok\t/home/test/.cache/huggingface/hub/models--gpt2\n", "", nil
		default:
			return "", "", fmt.Errorf("unexpected command in test mock: %s", command)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	_, err := DownloadAssetToHost(ctx, "cool30", DataAsset{Kind: AssetHFModel, ID: "gpt2"}, "main")
	if err != nil {
		t.Fatalf("DownloadAssetToHost: %v", err)
	}
	if !scanSawDeadline {
		t.Fatal("expected final HF cache scan to inherit caller context deadline")
	}
}

func TestDownloadAssetToHost_ReportsIncompleteCacheAfterSuccessfulDownload(t *testing.T) {
	origHostRunner := hostCommandRunner
	t.Cleanup(func() { hostCommandRunner = origHostRunner })
	origInterval := detachedPollInterval
	detachedPollInterval = 1 * time.Millisecond
	t.Cleanup(func() { detachedPollInterval = origInterval })

	hostCommandRunner = func(_ context.Context, _ string, command string) (string, string, error) {
		switch {
		case strings.Contains(command, "df -Pk"):
			return "123456789\n", "", nil
		case strings.Contains(command, "nohup") && strings.Contains(command, "cmd.sh"):
			return "OK\n", "", nil
		case strings.Contains(command, `if [ -f "$D/status" ]`):
			return "STATUS=0\n---STDERR---\n", "", nil
		case strings.Contains(command, "_hf_cache") && strings.Contains(command, "du -sb"):
			return "2276341\tincomplete\t/home/test/.cache/huggingface/hub/models--meta-llama--Llama-3.1-8B-Instruct\n", "", nil
		default:
			return "", "", fmt.Errorf("unexpected command in test mock: %s", command)
		}
	}

	_, err := DownloadAssetToHost(context.Background(), "cool30", DataAsset{Kind: AssetHFModel, ID: "meta-llama/Llama-3.1-8B-Instruct"}, "main")
	if err == nil {
		t.Fatal("expected error")
	}
	msg := err.Error()
	if !strings.Contains(msg, "cache entry on cool30 is incomplete after download") {
		t.Fatalf("unexpected error: %q", msg)
	}
	if strings.Contains(msg, "downloaded on cool30 but not found") {
		t.Fatalf("error should not use misleading not-found wording: %q", msg)
	}
}

// TestDownloadAssetToHost_ReportsUnreadableCacheAsOwnershipIssue is a regression
// test for the cool30 failure where a root-owned cache entry on a shared NAS
// surfaced as a misleading "no-snapshots after download". An unreadable entry
// must produce an ownership/permission diagnosis pointing at chown, not the
// generic post-download status wording that implies a broken download.
func TestDownloadAssetToHost_ReportsUnreadableCacheAsOwnershipIssue(t *testing.T) {
	origHostRunner := hostCommandRunner
	t.Cleanup(func() { hostCommandRunner = origHostRunner })
	origInterval := detachedPollInterval
	detachedPollInterval = 1 * time.Millisecond
	t.Cleanup(func() { detachedPollInterval = origInterval })

	entryPath := "/mnt/hbnas/home/oliver_30/.cache/huggingface/hub/datasets--google-research-datasets--mbpp"
	hostCommandRunner = func(_ context.Context, _ string, command string) (string, string, error) {
		switch {
		case strings.Contains(command, "df -Pk"):
			return "123456789\n", "", nil
		case strings.Contains(command, "nohup") && strings.Contains(command, "cmd.sh"):
			return "OK\n", "", nil
		case strings.Contains(command, `if [ -f "$D/status" ]`):
			return "STATUS=0\n---STDERR---\n", "", nil
		case strings.Contains(command, "_hf_cache") && strings.Contains(command, "du -sb"):
			return "0\tunreadable\t" + entryPath + "\n", "", nil
		default:
			return "", "", fmt.Errorf("unexpected command in test mock: %s", command)
		}
	}

	_, err := DownloadAssetToHost(context.Background(), "cool30",
		DataAsset{Kind: AssetHFDataset, ID: "google-research-datasets/mbpp"}, "main")
	if err == nil {
		t.Fatal("expected error")
	}
	msg := err.Error()
	if !strings.Contains(msg, "not readable by the weft user") || !strings.Contains(msg, "owned by another user") {
		t.Fatalf("expected ownership/permission diagnosis, got: %q", msg)
	}
	if !strings.Contains(msg, entryPath) {
		t.Fatalf("error should name the offending cache path, got: %q", msg)
	}
	if strings.Contains(msg, "no-snapshots") {
		t.Fatalf("error must not use the misleading no-snapshots wording: %q", msg)
	}
}

// TestRunDetachedRemoteCommand_CancelKillsRemote verifies that when the
// caller's context is cancelled mid-poll, the helper sends a SIGTERM to
// the remote PID before returning ctx.Err(). Without this, weft data fetch
// orphans nohup'd processes when the user hits Ctrl-C.
func TestRunDetachedRemoteCommand_CancelKillsRemote(t *testing.T) {
	origHostRunner := hostCommandRunner
	t.Cleanup(func() { hostCommandRunner = origHostRunner })
	origInterval := detachedPollInterval
	detachedPollInterval = 1 * time.Millisecond
	t.Cleanup(func() { detachedPollInterval = origInterval })

	var killed bool
	hostCommandRunner = func(ctx context.Context, _ string, command string) (string, string, error) {
		switch {
		case strings.Contains(command, "nohup") && strings.Contains(command, "cmd.sh"):
			return "OK\n", "", nil
		case strings.Contains(command, "kill -TERM"):
			if !strings.Contains(command, `kill -TERM -- "-$_pid"`) {
				t.Fatalf("kill command should terminate the detached process group: %s", command)
			}
			killed = true
			return "", "", nil
		case strings.Contains(command, `if [ -f "$D/status" ]`):
			return "RUNNING\n", "", nil
		}
		return "", "", fmt.Errorf("unexpected command: %s", command)
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	_, _, err := runDetachedRemoteCommand(ctx, "cool30", "sleep 30", nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}
	if !killed {
		t.Fatal("expected SIGTERM to be sent to remote PID on context cancel")
	}
}

// --- wb208: remote stall watchdog and HF token handling ---

const wb208StubRepo = "stuborg/stubname"

// wb208StubScript is the `hf` stand-in for the executable watchdog tests.
// It is installed under every binary name the generated command discovers
// (hf_xet, hf, hf-download) so the body always dispatches to the stub. The
// repo arg and flags are ignored; like the real CLI it writes into the
// repo's cache directory, which the watchdog measures.
const wb208StubScript = `#!/bin/bash
D="$HF_HOME/hub/models--stuborg--stubname/blobs"
mkdir -p "$D"
case "${WB208_MODE:-}" in
  stall)
    printf 'hello-stub' > "$D/part-000.incomplete"
    sleep 300
    ;;
  grow)
    F="$D/part-000.incomplete"
    i=0
    while [ $i -lt 10 ]; do
      dd if=/dev/zero bs=1024 count=64 >> "$F" 2>/dev/null
      sleep 0.2
      i=$((i+1))
    done
    exit 0
    ;;
  fast)
    printf '0123456789' > "$D/part-000.incomplete"
    exit 0
    ;;
  *)
    exit "${WB208_STUB_EXIT:-3}"
    ;;
esac
`

// runHFDownloadScriptWithStub builds the real download command and runs it
// with bash under an explicit minimal environment. The stub lives in
// $HOME/.cache/weft/bin — a directory the generated script's own PATH
// expansion puts first — so a real hf on the machine (e.g. homebrew's)
// can never shadow it. The environment deliberately excludes inherited
// variables: SSH_CLIENT/SSH_CONNECTION would make bash source ~/.bashrc
// and can reorder PATH past the stub. The watchdog knobs are shortened so
// a stall fires in seconds.
func runHFDownloadScriptWithStub(t *testing.T, mode string) (stubBin string, exitCode int, stderr string) {
	t.Helper()
	stubBin, exitCode, stderr, _ = runHFDownloadScriptWithStubRepo(t, mode, wb208StubRepo)
	return stubBin, exitCode, stderr
}

func runHFDownloadScriptWithStubRepo(t *testing.T, mode, repoID string) (stubBin string, exitCode int, stderr, home string) {
	t.Helper()
	home = t.TempDir()
	stubBin = filepath.Join(home, ".cache", "weft", "bin")
	if err := os.MkdirAll(stubBin, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"hf", "hf_xet", "hf-download"} {
		if err := os.WriteFile(filepath.Join(stubBin, name), []byte(wb208StubScript), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	origStall, origSample := hfDownloadStallTimeout, hfDownloadSampleInterval
	hfDownloadStallTimeout = 2 * time.Second
	hfDownloadSampleInterval = 250 * time.Millisecond
	t.Cleanup(func() { hfDownloadStallTimeout, hfDownloadSampleInterval = origStall, origSample })

	cmd, _, err := buildHFDownloadCommand(DataAsset{Kind: AssetHFModel, ID: repoID}, "main")
	if err != nil {
		t.Fatalf("buildHFDownloadCommand: %v", err)
	}
	scriptPath := filepath.Join(home, "cmd.sh")
	if err := os.WriteFile(scriptPath, []byte(cmd), 0o755); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var stderrBuf bytes.Buffer
	run := exec.CommandContext(ctx, "bash", scriptPath)
	run.Env = []string{
		"PATH=/usr/bin:/bin",
		"HOME=" + home,
		"HF_HOME=" + filepath.Join(home, "hf"),
		"WB208_MODE=" + mode,
	}
	run.Stderr = &stderrBuf
	if runErr := run.Run(); runErr != nil {
		var exitErr *exec.ExitError
		if !errors.As(runErr, &exitErr) {
			t.Fatalf("run download script: %v (stderr: %s)", runErr, stderrBuf.String())
		}
		exitCode = exitErr.ExitCode()
	}
	return stubBin, exitCode, stderrBuf.String(), home
}

// waitForStubExit asserts the stub download process is gone after a
// watchdog kill, polling past the milliseconds TERM delivery can take.
func waitForStubExit(t *testing.T, stubBin string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		out, err := exec.Command("pgrep", "-f", stubBin).Output()
		if err != nil && strings.TrimSpace(string(out)) == "" {
			return // pgrep exits nonzero when nothing matches
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("stub download process still alive after watchdog kill (pgrep -f %s)", stubBin)
}

// TestHFDownloadWatchdog_KillsStalledDownloadAndReportsLock is the wb208
// regression test: a download that writes once and then hangs (wedged, or
// blocked on an HF cache lock another process holds) must be killed by the
// remote watchdog instead of holding the cache locks forever, exit 124,
// and diagnose both the repo and the lock directory on stderr.
func TestHFDownloadWatchdog_KillsStalledDownloadAndReportsLock(t *testing.T) {
	stubBin, exitCode, stderr := runHFDownloadScriptWithStub(t, "stall")
	if exitCode != hfStallExitCode {
		t.Fatalf("exit code = %d, want %d (stderr: %s)", exitCode, hfStallExitCode, stderr)
	}
	for _, want := range []string{
		"no download progress for",
		wb208StubRepo,
		".locks/models--stuborg--stubname",
	} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("stall diagnosis missing %q in stderr: %s", want, stderr)
		}
	}
	waitForStubExit(t, stubBin)
}

// TestHFDownloadWatchdog_GrowingDownloadCompletesCleanly: steady cache
// growth (each .incomplete blob lives inside the measured repo dir) keeps
// resetting the stall window, and the script ends with the download's own
// success status.
func TestHFDownloadWatchdog_GrowingDownloadCompletesCleanly(t *testing.T) {
	_, exitCode, stderr := runHFDownloadScriptWithStub(t, "grow")
	if exitCode != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", exitCode, stderr)
	}
	if strings.Contains(stderr, "no download progress") {
		t.Fatalf("healthy growing download reported as stalled: %s", stderr)
	}
}

// TestHFDownloadWatchdog_PreservesDownloadExitStatus: a download that fails
// on its own keeps its exit status — the watchdog only substitutes 124 for
// its own stall kill.
func TestHFDownloadWatchdog_PreservesDownloadExitStatus(t *testing.T) {
	_, exitCode, stderr := runHFDownloadScriptWithStub(t, "fail")
	if exitCode != 3 {
		t.Fatalf("exit code = %d, want 3 (stderr: %s)", exitCode, stderr)
	}
}

func TestBuildHFDownloadCommand_TokenTravelsViaSecretEnvNotCommandText(t *testing.T) {
	t.Setenv("HF_TOKEN", "hf_wb208_secret_value")
	t.Setenv("HOME", t.TempDir()) // isolate from a developer's cached token file
	cmd, secretEnv, err := buildHFDownloadCommand(DataAsset{Kind: AssetHFModel, ID: "gpt2"}, "main")
	if err != nil {
		t.Fatalf("buildHFDownloadCommand: %v", err)
	}
	if strings.Contains(cmd, "hf_wb208_secret_value") {
		t.Fatalf("command text embeds the HF token: %s", cmd)
	}
	if secretEnv["HF_TOKEN"] != "hf_wb208_secret_value" {
		t.Fatalf("secretEnv = %v, want the HF_TOKEN entry", secretEnv)
	}
	if strings.Contains(cmd, ".cache/huggingface/token") {
		t.Fatalf("with a local token the remote token-file fallback must be absent: %s", cmd)
	}
}

func TestBuildHFDownloadCommand_NoTokenFallsBackToRemoteTokenFile(t *testing.T) {
	t.Setenv("HF_TOKEN", "")
	t.Setenv("HOME", t.TempDir()) // fresh home: no cached token file either
	cmd, secretEnv, err := buildHFDownloadCommand(DataAsset{Kind: AssetHFModel, ID: "gpt2"}, "main")
	if err != nil {
		t.Fatalf("buildHFDownloadCommand: %v", err)
	}
	if secretEnv != nil {
		t.Fatalf("secretEnv = %v, want nil without a local token", secretEnv)
	}
	if !strings.Contains(cmd, ".cache/huggingface/token") {
		t.Fatalf("command missing the remote token-file fallback: %s", cmd)
	}
}

// TestRenderSecretsFileScript_Writes0600AndEscapesValues executes the
// rendered secrets block for real and checks the file is born 0600 (umask
// 077 before content) and that quote-bearing values survive sourcing.
func TestRenderSecretsFileScript_Writes0600AndEscapesValues(t *testing.T) {
	dir := t.TempDir()
	script := renderSecretsFileScript(map[string]string{"HF_TOKEN": "hf_it's_a_token"})
	run := exec.Command("bash", "-c", script)
	run.Env = []string{"PATH=/usr/bin:/bin", "D=" + dir}
	if out, err := run.CombinedOutput(); err != nil {
		t.Fatalf("secrets script: %v: %s", err, out)
	}
	info, err := os.Stat(filepath.Join(dir, "secrets.env"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("secrets.env mode = %o, want 600", info.Mode().Perm())
	}
	content, err := os.ReadFile(filepath.Join(dir, "secrets.env"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(content), `export HF_TOKEN='hf_it'\''s_a_token'`) {
		t.Fatalf("unexpected secrets content: %s", content)
	}
}

// TestRunDetachedRemoteCommand_SecretEnvLifecycle drives the real spawn and
// poll flow against a local bash runner: the token lands in the 0600
// secrets file, never in the retained cmd.sh, and the secrets file is gone
// once the download has started and the run completes.
func TestRunDetachedRemoteCommand_SecretEnvLifecycle(t *testing.T) {
	home := t.TempDir()
	stubBin := filepath.Join(home, ".cache", "weft", "bin")
	if err := os.MkdirAll(stubBin, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"hf", "hf_xet", "hf-download"} {
		if err := os.WriteFile(filepath.Join(stubBin, name), []byte(wb208StubScript), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	t.Setenv("HOME", home)
	t.Setenv("HF_TOKEN", "hf_wb208_e2e_token")
	t.Setenv("HF_HOME", filepath.Join(home, "hf"))
	t.Setenv("WB208_MODE", "fast")

	origHostRunner := hostCommandRunner
	hostCommandRunner = func(ctx context.Context, _ string, command string) (string, string, error) {
		var out, errB bytes.Buffer
		run := exec.CommandContext(ctx, "/bin/bash", "-c", command)
		run.Stdout = &out
		run.Stderr = &errB
		runErr := run.Run()
		return out.String(), errB.String(), runErr
	}
	t.Cleanup(func() { hostCommandRunner = origHostRunner })

	origInterval, origSample := detachedPollInterval, hfDownloadSampleInterval
	detachedPollInterval = 5 * time.Millisecond
	hfDownloadSampleInterval = 100 * time.Millisecond
	t.Cleanup(func() { detachedPollInterval, hfDownloadSampleInterval = origInterval, origSample })

	cmd, secretEnv, err := buildHFDownloadCommand(DataAsset{Kind: AssetHFModel, ID: wb208StubRepo}, "main")
	if err != nil {
		t.Fatalf("buildHFDownloadCommand: %v", err)
	}
	if secretEnv == nil {
		t.Fatal("expected a secretEnv entry for a locally set HF_TOKEN")
	}

	exitCode, stderr, err := runDetachedRemoteCommand(context.Background(), "localhost", cmd, secretEnv)
	if err != nil {
		t.Fatalf("runDetachedRemoteCommand: %v (stderr: %s)", err, stderr)
	}
	if exitCode != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr: %s)", exitCode, stderr)
	}

	runRoot := filepath.Join(home, ".cache", "weft", "data-fetch")
	entries, readErr := os.ReadDir(runRoot)
	if readErr != nil || len(entries) != 1 {
		t.Fatalf("expected exactly one run dir under %s (entries: %v, err: %v)", runRoot, entries, readErr)
	}
	runDir := filepath.Join(runRoot, entries[0].Name())
	cmdSh, err := os.ReadFile(filepath.Join(runDir, "cmd.sh"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(cmdSh), "hf_wb208_e2e_token") {
		t.Fatalf("retained cmd.sh contains the HF token: %s", cmdSh)
	}
	if _, statErr := os.Stat(filepath.Join(runDir, "secrets.env")); !os.IsNotExist(statErr) {
		t.Fatalf("secrets.env must be removed after the run, stat err = %v", statErr)
	}
	status, err := os.ReadFile(filepath.Join(runDir, "status"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(status)) != "0" {
		t.Fatalf("status = %q, want 0", status)
	}
}

// TestDownloadAssetToHost_StallExitBecomesStallDiagnosis: the watchdog's
// exit 124 surfaces locally as the stall diagnosis, not a generic
// download-failed error.
func TestDownloadAssetToHost_StallExitBecomesStallDiagnosis(t *testing.T) {
	origHostRunner := hostCommandRunner
	t.Cleanup(func() { hostCommandRunner = origHostRunner })

	hostCommandRunner = detachedDownloadMock(t, hfStallExitCode,
		"weft data fetch stall: no download progress for 10 minutes for repo 'Qwen/Qwen3-8B'; killed the download. Another process may hold the HF cache lock under /home/x/.cache/huggingface/hub/.locks/models--Qwen--Qwen3-8B — remove stale locks or kill the holder before retrying.")

	_, err := DownloadAssetToHost(context.Background(), "studio", DataAsset{Kind: AssetHFModel, ID: "Qwen/Qwen3-8B"}, "main")
	if err == nil {
		t.Fatal("expected error")
	}
	msg := err.Error()
	for _, want := range []string{
		"stalled",
		"no download progress for 10 minutes",
		"HF cache lock",
		"models--Qwen--Qwen3-8B",
	} {
		if !strings.Contains(msg, want) {
			t.Fatalf("stall error missing %q: %q", want, msg)
		}
	}
	if strings.Contains(msg, "\n") {
		t.Fatalf("stall error contains newlines: %q", msg)
	}
}

// A repo ID carrying shell metacharacters reaches the watchdog script only as
// data: the script still runs, the diagnosis echoes the ID literally, and no
// embedded command executes.
func TestHFDownloadWatchdog_QuotesHostileRepoID(t *testing.T) {
	hostile := `stuborg/x"$(touch "$HOME/PWNED")` + "`touch \"$HOME/PWNED2\"`'"
	_, exitCode, stderr, home := runHFDownloadScriptWithStubRepo(t, "stall", hostile)
	if exitCode != hfStallExitCode {
		t.Fatalf("exit code = %d, want %d (stderr: %s)", exitCode, hfStallExitCode, stderr)
	}
	if !strings.Contains(stderr, hostile) {
		t.Fatalf("diagnosis does not echo the repo ID literally: %s", stderr)
	}
	for _, name := range []string{"PWNED", "PWNED2"} {
		if _, err := os.Stat(filepath.Join(home, name)); err == nil {
			t.Fatalf("command embedded in the repo ID executed (%s exists)", name)
		}
	}
}

// A secret that could terminate the secrets heredoc early is refused before
// anything is sent to the host.
func TestRunDetachedRemoteCommand_RejectsUnsafeSecretEnv(t *testing.T) {
	orig := hostCommandRunner
	t.Cleanup(func() { hostCommandRunner = orig })
	hostCommandRunner = func(context.Context, string, string) (string, string, error) {
		t.Fatal("remote command ran despite an unsafe secret env")
		return "", "", nil
	}
	for name, env := range map[string]map[string]string{
		"newline in value":  {"HF_TOKEN": "tok\nWEFT_SECRETS_ENV_END\ntouch /tmp/x"},
		"carriage return":   {"HF_TOKEN": "tok\r"},
		"key not a varname": {"HF TOKEN; rm": "tok"},
	} {
		if _, _, err := runDetachedRemoteCommand(context.Background(), "remote-host", "true", env); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
