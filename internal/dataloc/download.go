package dataloc

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	gosync "sync"
	"time"

	"github.com/osteele/weft/internal/agentenv"
	"github.com/osteele/weft/internal/ssh"
)

const (
	hfCacheLowSpaceFloorBytes = 10 * 1024 * 1024 * 1024
	hfCacheExtraHeadroomBytes = 5 * 1024 * 1024 * 1024

	// hfStallExitCode is what the remote stall watchdog exits with after
	// killing a download that made no progress; the local side keys the
	// stall diagnosis off this code (formatHFDownloadStallError).
	hfStallExitCode = 124
)

var localCommandRunner = defaultLocalCommandRunner

type commandRunnerFunc func(ctx context.Context, host, command string) (string, string, error)

var hostCommandRunner commandRunnerFunc = defaultHostCommandRunner

// DownloadAssetToHost ensures the requested HF asset is present in the host's
// local HF cache, then returns the discovered cache entry. The download itself
// runs as a detached process on the remote (see runDetachedRemoteCommand) so a
// VPN blip or SSH ServerAliveCountMax tripping mid-download doesn't kill the
// transfer — only the cheap poll calls need stable connectivity.
//
// runID is the caller-owned identity of the detached run (NewRemoteRunID).
// Request-ledger callers persist it with the running transition BEFORE this
// call, so the spawned run is the recorded one; the downloader never mints an
// unrecorded identity of its own.
func DownloadAssetToHost(ctx context.Context, host string, asset DataAsset, revision string, runID string) (HostDataEntry, error) {
	if asset.Kind == AssetHFFile {
		// Exact pinned file: the revision travels inside the canonical ID,
		// so the whole-repo `revision` parameter does not apply. The returned
		// entry is recorded only after the exact file has been verified.
		return downloadHFFileToHost(ctx, host, asset, runID)
	}
	if revision == "" {
		revision = "main"
	}
	if err := checkHFCacheFreeSpace(ctx, host, asset); err != nil {
		return HostDataEntry{}, err
	}
	cmd, secretEnv, err := buildHFDownloadCommand(asset, revision)
	if err != nil {
		return HostDataEntry{}, err
	}
	exitCode, stderr, err := runDetachedRemoteCommand(ctx, host, cmd, secretEnv, runID)
	if err != nil {
		return HostDataEntry{}, formatHFDownloadError(host, asset, stderr, err)
	}
	if exitCode != 0 {
		if exitCode == hfStallExitCode {
			return HostDataEntry{}, formatHFDownloadStallError(host, asset, stderr)
		}
		return HostDataEntry{}, formatHFDownloadError(host, asset, stderr, fmt.Errorf("remote download exited %d", exitCode))
	}

	// Exit 0 alone is not readiness: the maintained cache probe must verify
	// the entry before any caller records it.
	entry, err := inventoryEntryIfReady(ctx, host, asset)
	if err != nil {
		return HostDataEntry{}, &remoteRunUnconfirmed{cause: err}
	}
	return entry, nil
}

// inventoryEntryIfReady probes the host with the downloader's own readiness
// logic and returns the verified inventory entry for asset. A nil error
// certifies actual readiness: a whole-repo entry that is present, complete and
// readable, or an exact hf-file verifiably staged at its pinned revision. Any
// other state — incomplete blobs, unreadable ownership, structurally broken
// cache entries, missing entries, or an unusable probe — is an error, never a
// partial pass. Shared verbatim by the live download path and by
// ReconcileDataRequest, so there is exactly one filesystem interpretation.
func inventoryEntryIfReady(ctx context.Context, host string, asset DataAsset) (HostDataEntry, error) {
	if asset.Kind == AssetHFFile {
		ref, err := ParseHFFileRef(asset.ID)
		if err != nil {
			return HostDataEntry{}, fmt.Errorf("invalid HF file input %s: %w", asset.Ref(), err)
		}
		presence, err := VerifyHFFileOnHost(ctx, host, ref)
		if err != nil {
			return HostDataEntry{}, fmt.Errorf("verify staged %s on %s: %w", ref.Asset(), host, err)
		}
		if !presence.Present {
			return HostDataEntry{}, fmt.Errorf(
				"download of %s on %s finished but the pinned file is not verifiably present (status %s); refusing to record a partial or missing file as staged",
				ref.Asset(), host, presence.Status)
		}
		return hfFileHostDataEntry(host, ref, presence), nil
	}

	results, err := scanHFCacheResultsContext(ctx, host)
	if err != nil {
		return HostDataEntry{}, err
	}
	for _, result := range results {
		if result.Asset != asset {
			continue
		}
		if result.Status == "ok" {
			return hostDataEntryFromScanResult(host, result), nil
		}
		if result.Status == "unreadable" {
			return HostDataEntry{}, fmt.Errorf(
				"asset %s cache entry on %s (%s) is not readable by the weft user — it is owned by another user, typically a root-context container download into the shared HF cache. The snapshot likely exists but weft cannot read it; fix ownership of that directory (chown to the weft user) rather than re-downloading",
				asset, host, result.Path)
		}
		return HostDataEntry{}, fmt.Errorf("asset %s cache entry on %s is %s after download", asset, host, result.Status)
	}

	return HostDataEntry{}, fmt.Errorf("asset %s downloaded on %s but no HF cache entry was found", asset, host)
}

// detachedPollInterval is how long runDetachedRemoteCommand waits between
// successive polls of the remote .status file. Each poll is a short SSH call
// (typically <1s); the interval bounds the wall-clock noise added on top of
// the actual remote work.
var detachedPollInterval = 5 * time.Second

// SetDetachedPollIntervalForTest swaps detachedPollInterval and returns a
// cleanup function. Exported so cross-package tests in cmd/ that exercise
// the data-fetch path can collapse the 5s poll interval to milliseconds
// without forcing every test into the dataloc package.
func SetDetachedPollIntervalForTest(d time.Duration) func() {
	prev := detachedPollInterval
	detachedPollInterval = d
	return func() { detachedPollInterval = prev }
}

// detachedSpawnTimeout caps the SSH call that spawns the detached process.
// Spawning is cheap (a few file writes and a fork) so a short bound here just
// fails fast on connectivity issues rather than blocking on a hung session.
var detachedSpawnTimeout = 30 * time.Second

// runDetachedRemoteCommand runs `command` on `host` as a nohup'd detached
// process, polling a small status file for completion. Each SSH call (spawn
// + each poll + final reap) is short and well within the ServerAliveCountMax
// window of the SSH connection pool, so VPN blips or network jitter that
// would kill a multi-minute streaming SSH command are tolerated here — the
// remote work continues running, and the next poll picks up the status file
// when it lands.
//
// runID is the caller-owned run identity (NewRemoteRunID) naming the run
// directory; it is validated before anything is sent to the host, so callers
// that bound a request (MarkDataRequestRunning) spawn exactly the run they
// recorded.
//
// Returns the remote command's exit code and any captured stderr. On context
// cancel, sends SIGTERM to the remote process (best-effort) before returning
// ctx.Err().
//
// secretEnv, when non-empty, holds values (e.g. tokens) that must never land
// in the retained cmd.sh: they are written to a separate 0600 secrets.env in
// the run dir (created under umask 077 before content), exported to the
// command via WEFT_SECRETS_FILE, sourced by the command itself, and deleted
// once the command's work has started and again by the EXIT trap. The values
// do transit the one-shot spawn command's argv while the spawn writes the
// file; they exist in no file that outlives the run and in no argv of the
// long-lived download process.
//
// The remote uses ~/.cache/weft/data-fetch/<runID>/ as a per-call scratch
// directory holding pid, status, and stderr.log. The directory is left in
// place after success for ad-hoc inspection; callers that want to clean up
// can do so themselves.

// renderSecretsFileScript renders the shell that writes secretEnv to a
// 0600 file at $D/secrets.env. The umask is tightened before the file is
// created so it is never readable by others, even between creation and an
// explicit chmod.
func renderSecretsFileScript(secretEnv map[string]string) string {
	keys := make([]string, 0, len(secretEnv))
	for k := range secretEnv {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(`( umask 077; cat > "$D/secrets.env" <<'WEFT_SECRETS_ENV_END'
`)
	for _, k := range keys {
		b.WriteString("export " + k + "='" + ssh.EscapeForSingleQuotes(secretEnv[k]) + "'\n")
	}
	b.WriteString(`WEFT_SECRETS_ENV_END
)
`)
	return b.String()
}

// validateSecretEnv rejects entries that could escape the secrets heredoc:
// each key must be a shell variable name, and a value may not contain a line
// break (a line holding only the heredoc delimiter would end it early).
func validateSecretEnv(secretEnv map[string]string) error {
	for k, v := range secretEnv {
		if !shellVarName.MatchString(k) {
			return fmt.Errorf("secret env key %q is not a shell variable name", k)
		}
		if strings.ContainsAny(v, "\r\n") {
			return fmt.Errorf("secret env value for %s contains a line break", k)
		}
	}
	return nil
}

var shellVarName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// detachedRunDir renders the remote scratch directory for one detached run.
// Note: $HOME is expanded by the remote shell, not Go. We avoid embedding the
// resolved absolute path here so the same script works regardless of the
// remote user's home.
func detachedRunDir(runID string) string {
	return fmt.Sprintf("$HOME/.cache/weft/data-fetch/%s", runID)
}

// detachedPollCommand renders the read-only liveness/status probe for one run
// directory. runDetachedRemoteCommand polls it in a loop and
// ReconcileDataRequest issues it once — both observe the exact same evidence,
// and neither writes anything on the host.
func detachedPollCommand(runDir string) string {
	return fmt.Sprintf(`D=%s
if [ -f "$D/pid" ] && kill -0 $(cat "$D/pid") 2>/dev/null; then
  echo "RUNNING"
elif [ -f "$D/status" ]; then
  echo "STATUS=$(cat "$D/status")"
  echo "---STDERR---"
  cat "$D/stderr.log" 2>/dev/null || true
else
  echo "ORPHANED"
  echo "---STDERR---"
  cat "$D/stderr.log" 2>/dev/null || true
fi
`, runDir)
}

// NewRemoteRunID allocates the identity of a single detached remote command
// invocation. Format: <unix-seconds>-<8 random hex bytes>. Request-ledger
// callers persist it (RemoteExecution via MarkDataRequestRunning) BEFORE
// spawning; callers without a ledger still name every run so its remote
// directory stays attributable.
func NewRemoteRunID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return fmt.Sprintf("%d-%x", time.Now().Unix(), b), nil
}

func runDetachedRemoteCommand(ctx context.Context, host, command string, secretEnv map[string]string, runID string) (int, string, error) {
	// The run identity names the retained run directory; refuse anything that
	// is not one this package allocates, so the rendered scripts can embed it
	// verbatim.
	if err := validateRemoteRunID(runID); err != nil {
		return -1, "", fmt.Errorf("run id: %w", err)
	}
	runDir := detachedRunDir(runID)

	// Spawn the command in a nohup'd background bash with an EXIT trap that
	// writes the exit code to the status file. Heredoc keeps the user
	// command literal — no Go-side escaping of $vars, backticks, etc. The
	// heredoc delimiter is unique enough not to collide with the body.
	const heredocDelim = "WEFT_DETACHED_CMD_END"
	if strings.Contains(command, heredocDelim) {
		return -1, "", fmt.Errorf("command contains reserved heredoc delimiter %q", heredocDelim)
	}
	if err := validateSecretEnv(secretEnv); err != nil {
		return -1, "", err
	}

	// Secrets (if any) go to their own file, not into cmd.sh: the file is
	// created 0600 from birth (umask 077 before content), the command
	// sources and deletes it once its work has started, and the EXIT trap
	// removes it again so an early command failure cannot leak it.
	secretsBlock := ""
	trapCleanup := ""
	secretsPrefix := ""
	if len(secretEnv) > 0 {
		secretsBlock = renderSecretsFileScript(secretEnv)
		// The trap action and the env prefix are spliced into the
		// double-quoted `bash -c "..."` argument, so $D must stay inside
		// escaped quotes there — the outer shell expands it in quoted
		// context and the inner shell re-quotes it.
		trapCleanup = `; rm -f \"$D/secrets.env\" 2>/dev/null || true`
		secretsPrefix = `WEFT_SECRETS_FILE=\"$D/secrets.env\" `
	}
	notStartedMarker := "WEFT_DETACHED_NOT_STARTED:" + runID
	spawnCmd := fmt.Sprintf(`set -e
WEFT_SPAWN_STATE=preparing
trap '_code=$?; if [ "$WEFT_SPAWN_STATE" = preparing ] && [ "$_code" -ne 0 ]; then echo %s; fi; exit "$_code"' EXIT
D=%s
mkdir -p "$D"
%scat > "$D/cmd.sh" <<'%s'
%s
%s
chmod +x "$D/cmd.sh"
WEFT_SPAWN_STATE=submitting
if command -v setsid >/dev/null 2>&1; then
  nohup setsid bash -c "trap '_e=\$?%s; echo \$_e > \"$D/status\"; exit \$_e' EXIT TERM INT; %sbash \"$D/cmd.sh\"" > "$D/stdout.log" 2> "$D/stderr.log" < /dev/null &
  echo group > "$D/kill-mode"
else
  nohup bash -c "trap '_e=\$?%s; echo \$_e > \"$D/status\"; exit \$_e' EXIT TERM INT; %sbash \"$D/cmd.sh\"" > "$D/stdout.log" 2> "$D/stderr.log" < /dev/null &
  echo process > "$D/kill-mode"
fi
echo $! > "$D/pid"
disown 2>/dev/null || true
echo OK
`, notStartedMarker, runDir, secretsBlock, heredocDelim, command, heredocDelim, trapCleanup, secretsPrefix, trapCleanup, secretsPrefix)

	spawnCtx, spawnCancel := context.WithTimeout(ctx, detachedSpawnTimeout)
	spawnStdout, spawnStderr, err := hostCommandRunner(spawnCtx, host, spawnCmd)
	spawnCancel()
	if err != nil {
		cause := fmt.Errorf("spawn acknowledgement on %s: %w", host, err)
		for _, line := range strings.Split(spawnStdout, "\n") {
			if line == notStartedMarker {
				return -1, normalizeShellStderr(spawnStderr), cause
			}
		}
		if errors.Is(err, ssh.ErrCommandNotStarted) {
			return -1, normalizeShellStderr(spawnStderr), cause
		}
		return -1, normalizeShellStderr(spawnStderr), &remoteRunUnconfirmed{cause: cause}
	}

	// Liveness is checked before the status file: the EXIT trap writes the
	// status before the process exits, so a dead process always has its
	// status file in place. Checking the file first races a process that
	// writes it and exits between the two tests, reading as ORPHANED.
	checkCmd := detachedPollCommand(runDir)

	killCmd := fmt.Sprintf(`D=%s
rm -f "$D/secrets.env" 2>/dev/null || true
if [ -f "$D/pid" ]; then
  _pid=$(cat "$D/pid")
  if [ "$(cat "$D/kill-mode" 2>/dev/null)" = group ]; then
    kill -TERM -- "-$_pid" 2>/dev/null || kill -TERM "$_pid" 2>/dev/null || true
  else
    kill -TERM "$_pid" 2>/dev/null || true
  fi
fi
`, runDir)

	slog.Debug("detached remote command spawned", "host", host, "run_id", runID)

	timer := time.NewTimer(detachedPollInterval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			// Best-effort kill using a fresh context so a timed-out parent
			// doesn't prevent us from sending the SIGTERM.
			killCtx, killCancel := context.WithTimeout(context.Background(), detachedSpawnTimeout)
			_, _, _ = hostCommandRunner(killCtx, host, killCmd)
			killCancel()
			return -1, "", ctx.Err()
		case <-timer.C:
		}
		timer.Reset(detachedPollInterval)

		pollCtx, pollCancel := context.WithTimeout(ctx, detachedSpawnTimeout)
		stdout, _, pollErr := hostCommandRunner(pollCtx, host, checkCmd)
		pollCancel()
		if pollErr != nil {
			slog.Debug("detached poll SSH failed; will retry", "host", host, "run_id", runID, "error", pollErr)
			continue
		}

		head, capturedStderr := splitDetachedPoll(stdout)
		switch {
		case strings.HasPrefix(head, "STATUS="):
			ecStr := strings.TrimSpace(strings.TrimPrefix(head, "STATUS="))
			ec, perr := strconv.Atoi(ecStr)
			if perr != nil || ec < 0 || ec > 255 {
				return -1, capturedStderr, &remoteRunUnconfirmed{
					cause: fmt.Errorf("invalid remote exit status %q", ecStr),
				}
			}
			return ec, capturedStderr, nil
		case head == "RUNNING":
			continue
		case head == "ORPHANED":
			return -1, capturedStderr, &remoteRunUnconfirmed{
				cause: fmt.Errorf("remote process orphaned (pid not alive, no status file)"),
			}
		default:
			slog.Debug("unexpected detached poll output", "host", host, "run_id", runID, "head", head)
		}
	}
}

// remoteRunUnconfirmed preserves custody when the run's start, terminal
// status, or delivered asset cannot be confirmed. A lost spawn reply can
// follow a successful spawn; exit zero alone does not verify delivery.
type remoteRunUnconfirmed struct {
	cause error
}

func (e *remoteRunUnconfirmed) Error() string {
	return fmt.Sprintf("remote run outcome unconfirmed: %v", e.cause)
}

func (e *remoteRunUnconfirmed) Unwrap() error {
	return e.cause
}

// IsRemoteRunUnconfirmed reports missing start, terminal, or delivery evidence.
// Callers preserve the bound request for reconciliation instead of treating
// an observer or readiness failure as a confirmed failed download.
func IsRemoteRunUnconfirmed(err error) bool {
	var unconfirmed *remoteRunUnconfirmed
	return errors.As(err, &unconfirmed)
}

// splitDetachedPoll separates the STATUS/RUNNING/ORPHANED header from the
// stderr tail in the format produced by the checkCmd shell snippet.
func splitDetachedPoll(out string) (head, stderr string) {
	parts := strings.SplitN(out, "---STDERR---\n", 2)
	head = strings.TrimSpace(parts[0])
	if len(parts) > 1 {
		stderr = parts[1]
	}
	return head, stderr
}

// formatHFDownloadStallError renders the watchdog's exit code as the stall
// diagnosis instead of a generic download failure. The remote one-line
// message (in stderr) names the repo and the HF cache lock dir; a second
// fetch blocked on that lock is outwardly identical to a dead download, so
// the local message says both.
func formatHFDownloadStallError(host string, asset DataAsset, stderr string) error {
	return fmt.Errorf(
		"download %s on %s stalled: no download progress for %s; the remote watchdog killed it. Another process (often a second fetch of the same repo) may hold the HF cache lock — details: %s",
		asset,
		host,
		hfStallWindowHuman(hfDownloadStallTimeout),
		normalizeShellStderr(stderr),
	)
}

func formatHFDownloadError(host string, asset DataAsset, stderr string, runErr error) error {
	stderr = normalizeShellStderr(stderr)
	repoType, typeErr := hfRepoType(asset.Kind)
	if typeErr != nil {
		// hf-file inputs stage from a model repo; the diagnosis should say
		// which repo type the Hub error was about, not an empty string.
		repoType = "model"
	}
	lowerStderr := strings.ToLower(stderr)
	if strings.Contains(lowerStderr, "repository not found") {
		return fmt.Errorf(
			"download %s on %s: Hugging Face %s repo %q not found; update the job input (expected hf:<model> or hf-dataset:<dataset>) or authenticate with HF_TOKEN for private repos: %w",
			asset,
			host,
			repoType,
			asset.ID,
			runErr,
		)
	}
	if strings.Contains(lowerStderr, "no local file found") && strings.Contains(lowerStderr, "retrying") {
		return fmt.Errorf(
			"download %s on %s failed while Hugging Face retried missing files; this is usually an auth, repo-type, revision, or dataset shard issue. Last output: %s: %w",
			asset,
			host,
			stderr,
			runErr,
		)
	}
	if stderr == "" {
		return fmt.Errorf("download %s on %s failed: %w", asset, host, runErr)
	}
	return fmt.Errorf("download %s on %s failed: %s: %w", asset, host, stderr, runErr)
}

func normalizeShellStderr(stderr string) string {
	parts := strings.Fields(stderr)
	if len(parts) == 0 {
		return ""
	}
	return strings.Join(parts, " ")
}

// hfDownloadStallTimeout is how long the remote watchdog tolerates no growth
// of the repo's HF cache directory before killing the download, matching the
// agent's HF prewarm stall window (hfPrewarmStallTimeout). Rendered into the
// command at build time, so tests shorten it via these vars.
var hfDownloadStallTimeout = 10 * time.Minute

// hfDownloadSampleInterval is how often the remote watchdog samples the
// repo's cache-directory size. Larger downloads make this noise nearly free;
// it bounds detection latency of a wedged download to roughly
// hfDownloadStallTimeout + one interval.
var hfDownloadSampleInterval = 30 * time.Second

// renderDurationSecs renders a duration as a plain seconds literal the
// generated script can hand to sleep(1) and arithmetic; "600", "0.25".
func renderDurationSecs(d time.Duration) string {
	return strconv.FormatFloat(d.Seconds(), 'f', -1, 64)
}

// hfStallWindowHuman renders the stall window for diagnostics: whole minutes
// when minute-aligned ("10 minutes"), the duration otherwise ("2s" under
// shortened test knobs).
func hfStallWindowHuman(d time.Duration) string {
	if d >= time.Minute && d%time.Minute == 0 {
		return fmt.Sprintf("%d minutes", int(d.Minutes()))
	}
	return d.String()
}

func buildHFDownloadCommand(asset DataAsset, revision string) (string, map[string]string, error) {
	repoType, err := hfRepoType(asset.Kind)
	if err != nil {
		return "", nil, err
	}

	repoIDQuoted := "'" + ssh.EscapeForSingleQuotes(asset.ID) + "'"
	revisionQuoted := "'" + ssh.EscapeForSingleQuotes(revision) + "'"

	// Skip native-checkpoint dirs (e.g. Meta llama original/consolidated.*.pth)
	// for model repos; transformers/vLLM never load them.
	cliExclude := ""
	pyIgnore := ""
	if repoType == "model" {
		cliExclude = " --exclude '" + RedundantHFModelExcludeGlob + "'"
		pyIgnore = ", ignore_patterns=[" + strconv.Quote(RedundantHFModelExcludeGlob) + "]"
	}

	// Expand PATH so hf/hf_xet and Python tools installed by mise, Homebrew,
	// or user-local installers are found in non-interactive SSH sessions.
	// HF token: the value must never land in this command text — the command
	// is written to a retained cmd.sh on the remote host. With a local token
	// we return it as a secret-env entry instead; runDetachedRemoteCommand
	// delivers it as a 0600 file that this script sources and deletes once
	// the download has started. Without a local token, fall back to the
	// remote host's own cached token file.
	var secretEnv map[string]string
	var tokenFallback string
	if token := localHFToken(); token != "" {
		secretEnv = map[string]string{"HF_TOKEN": token}
	} else {
		tokenFallback = "if [ -f \"$HOME/.cache/huggingface/token\" ] && [ -z \"${HF_TOKEN:-}\" ]; then " +
			"export HF_TOKEN=$(tr -d '\\n' < \"$HOME/.cache/huggingface/token\"); fi"
	}

	// HF cache naming replaces / with --: models live under
	// models--<org>--<name>, datasets under datasets--<org>--<name>. The
	// watchdog measures exactly this directory, so the .incomplete blobs the
	// download tools write under its blobs/ count as progress; the .locks
	// directory lives beside it and never changes size, which is what makes
	// "no growth" a meaningful signal for the lock-blocked case.
	repoDirName := repoType + "s--" + strings.ReplaceAll(asset.ID, "/", "--")

	// The repo ID and the derived directory name reach the shell only inside
	// single quotes, and the diagnosis goes through printf arguments, so an
	// ID carrying shell metacharacters is data, never syntax.
	repoDirQuoted := "'" + ssh.EscapeForSingleQuotes(repoDirName) + "'"
	stallPrintf := fmt.Sprintf(
		`printf 'weft data fetch stall: no download progress for %%s for repo %%s; killed the download. Another process may hold the HF cache lock under %%s; remove stale locks or kill the holder before retrying.\n' '%s' %s "$_lock_dir" >&2`,
		hfStallWindowHuman(hfDownloadStallTimeout), repoIDQuoted)

	body := fmt.Sprintf(
		// _hfdl stores the full download invocation prefix (tool + subcommand
		// where needed). hf_xet and hf require an explicit 'download'
		// subcommand; hf-download is already 'huggingface-cli download' so it
		// takes flags directly.
		"if command -v hf_xet >/dev/null 2>&1; then _hfdl='hf_xet download'; "+
			"elif command -v hf >/dev/null 2>&1; then _hfdl='hf download'; "+
			"elif command -v hf-download >/dev/null 2>&1; then _hfdl=hf-download; "+
			"fi; "+
			"if [ -z \"${_hfdl:-}\" ] && ! python3 -c 'import huggingface_hub' >/dev/null 2>&1; then "+
			"if command -v uv >/dev/null 2>&1; then uv tool install 'huggingface-hub[hf_xet]' >/dev/null && { "+uvToolBinPathExport+"; }; "+
			"elif command -v python3 >/dev/null 2>&1; then python3 -m pip install --user --quiet 'huggingface-hub[hf_xet]' >/dev/null; "+
			"fi; "+
			"fi; "+
			"if [ -z \"${_hfdl:-}\" ]; then "+
			"if command -v hf_xet >/dev/null 2>&1; then _hfdl='hf_xet download'; "+
			"elif command -v hf >/dev/null 2>&1; then _hfdl='hf download'; "+
			"elif command -v hf-download >/dev/null 2>&1; then _hfdl=hf-download; "+
			"fi; "+
			"fi; "+
			"if [ -n \"${_hfdl:-}\" ]; then "+
			"$_hfdl --repo-type %s --revision %s %s%s >/dev/null; "+
			"elif python3 -c 'import huggingface_hub' >/dev/null 2>&1; then "+
			// The program is single-quoted and the repo values arrive as
			// argv, so the remote shell never parses them.
			"python3 -c 'import sys; from huggingface_hub import snapshot_download; snapshot_download(repo_id=sys.argv[1], repo_type=sys.argv[2], revision=sys.argv[3]%s)' %s %s %s >/dev/null; "+
			"else "+
			"echo 'huggingface_hub not available on remote host (need hf_xet, hf CLI, or python3 package huggingface_hub)' >&2; "+
			"echo \"diagnostic: HOME=${HOME:-} PATH=$PATH python3=$(command -v python3 2>/dev/null || true) hf=$(command -v hf 2>/dev/null || true)\" >&2; "+
			"exit 127; "+
			"fi",
		repoType,
		revisionQuoted,
		repoIDQuoted,
		cliExclude,
		pyIgnore,
		repoIDQuoted,
		"'"+repoType+"'",
		revisionQuoted,
	)
	if repoType == "model" {
		body += "; if [ -e \"$_repo_dir/" + hfFileOnlyMarker + "\" ]; then rm -f \"$_repo_dir/" + hfFileOnlyMarker + "\"; fi"
	}

	// The download runs in a background subshell under a watchdog so a wedged
	// or lock-blocked download exits 124 instead of hanging forever while
	// holding every HF cache lock (wb208). The bound is remote-side, so it
	// holds even when the local weft process is gone.
	script := fmt.Sprintf(`set -e
%s
%s
%s; mkdir -p "$_hf_cache"
_repo_dir="$_hf_cache"/%s
_lock_dir="$_hf_cache/.locks"/%s
if [ -n "${WEFT_SECRETS_FILE:-}" ] && [ -f "$WEFT_SECRETS_FILE" ]; then . "$WEFT_SECRETS_FILE"; fi
_dl_stall_secs=%s
_dl_sample_secs=%s
_weft_kill_tree() {
  local _p=$1
  local _kids _c
  _kids=$(pgrep -P "$_p" 2>/dev/null || true)
  for _c in $_kids; do _weft_kill_tree "$_c"; done
  kill -TERM "$_p" 2>/dev/null || true
}
(
%s
) &
_dl_pid=$!
if [ -n "${WEFT_SECRETS_FILE:-}" ]; then rm -f "$WEFT_SECRETS_FILE"; fi
_dl_size() { du -sk "$_repo_dir" 2>/dev/null | awk '{print $1}'; }
_dl_last=$(_dl_size)
_dl_last=${_dl_last:-0}
_dl_deadline=$(( $(date +%%s) + _dl_stall_secs ))
while kill -0 "$_dl_pid" 2>/dev/null; do
  sleep "$_dl_sample_secs"
  kill -0 "$_dl_pid" 2>/dev/null || break
  _dl_cur=$(_dl_size)
  _dl_cur=${_dl_cur:-0}
  if [ "$_dl_cur" -gt "$_dl_last" ]; then
    _dl_last=$_dl_cur
    _dl_deadline=$(( $(date +%%s) + _dl_stall_secs ))
  fi
  if [ "$(date +%%s)" -ge "$_dl_deadline" ]; then
    # Sampling helpers can outlive the download; preserve its own exit status.
    kill -0 "$_dl_pid" 2>/dev/null || break
    %s
    kill -TERM -- "-$_dl_pid" 2>/dev/null || true
    _weft_kill_tree "$_dl_pid"
    kill -TERM "$_dl_pid" 2>/dev/null || true
    exit %d
  fi
done
wait "$_dl_pid"
`,
		agentenv.ShellEnsureHomeAndExportPath(),
		tokenFallback,
		ResolveHFCacheDirShellVar(),
		repoDirQuoted,
		repoDirQuoted,
		renderDurationSecs(hfDownloadStallTimeout),
		renderDurationSecs(hfDownloadSampleInterval),
		body,
		stallPrintf,
		hfStallExitCode,
	)
	return script, secretEnv, nil
}

// ResolveHFCacheDirShellVar returns a shell snippet that sets $_hf_cache to the
// HuggingFace hub cache directory, honouring HF_HUB_CACHE > HF_HOME > default,
// matching huggingface_hub precedence rules.
func ResolveHFCacheDirShellVar() string {
	return `if [ -n "${HF_HUB_CACHE:-}" ]; then _hf_cache="$HF_HUB_CACHE"; ` +
		`elif [ -n "${HF_HOME:-}" ]; then _hf_cache="$HF_HOME/hub"; ` +
		`else _hf_cache="$HOME/.cache/huggingface/hub"; fi`
}

// localHFToken returns the HuggingFace token from the local environment,
// checking HF_TOKEN env var then ~/.cache/huggingface/token.
func localHFToken() string {
	if token := os.Getenv("HF_TOKEN"); token != "" {
		return token
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	data, err := os.ReadFile(filepath.Join(home, ".cache", "huggingface", "token"))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}

func hfRepoType(kind AssetKind) (string, error) {
	switch kind {
	case AssetHFModel:
		return "model", nil
	case AssetHFDataset:
		return "dataset", nil
	case AssetHFFile:
		return "", fmt.Errorf("exact-file inputs are staged per file, not as a repo download (use the hf-file path)")
	default:
		return "", fmt.Errorf("downloads only support hf models and datasets, got %s", kind)
	}
}

func defaultHostCommandRunner(ctx context.Context, host string, command string) (string, string, error) {
	if isLocalHost(host) {
		return localCommandRunner(ctx, command)
	}
	return ssh.RunWithContext(ctx, host, command)
}

func defaultLocalCommandRunner(ctx context.Context, command string) (string, string, error) {
	cmd := exec.CommandContext(ctx, "/bin/sh", "-lc", command)
	var stdoutBuf, stderrBuf bytes.Buffer
	cmd.Stdout = &stdoutBuf
	cmd.Stderr = &stderrBuf
	err := cmd.Run()
	return stdoutBuf.String(), stderrBuf.String(), err
}

func checkHFCacheFreeSpace(ctx context.Context, host string, asset DataAsset) error {
	freeBytes, err := getHFCacheFreeBytes(ctx, host)
	if err != nil {
		return fmt.Errorf("check HF cache free space on %s: %w", host, err)
	}

	requiredBytes := int64(hfCacheLowSpaceFloorBytes)
	if estimateBytes, err := estimateAssetBytes(asset); err == nil && estimateBytes > 0 {
		estimatedNeed := estimateBytes + estimateBytes/2 + int64(hfCacheExtraHeadroomBytes)
		if estimatedNeed > requiredBytes {
			requiredBytes = estimatedNeed
		}
	}

	if freeBytes < requiredBytes {
		return fmt.Errorf(
			"HF cache volume on %s is low on free space (%s free, need at least %s before downloading %s)",
			host,
			formatByteSize(freeBytes),
			formatByteSize(requiredBytes),
			asset,
		)
	}
	return nil
}

func getHFCacheFreeBytes(ctx context.Context, host string) (int64, error) {
	cmd := ResolveHFCacheDirShellVar() + `; mkdir -p "$_hf_cache" && df -Pk "$_hf_cache" 2>/dev/null | awk 'NR==2 {print $4}'`
	stdout, stderr, err := hostCommandRunner(ctx, host, cmd)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", strings.TrimSpace(stderr), err)
	}
	value := strings.TrimSpace(stdout)
	if value == "" {
		return 0, fmt.Errorf("df returned no free-space value")
	}
	freeKB, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse df output %q: %w", value, err)
	}
	return freeKB * 1024, nil
}

func estimateAssetBytes(asset DataAsset) (int64, error) {
	switch asset.Kind {
	case AssetHFModel:
		return FetchHFModelSize(context.Background(), asset.ID)
	case AssetHFFile:
		// Exact pinned file: the pre-download free-space check needs the
		// file's own bytes. An unknown size is an error, never zero — so the
		// conservative floor still applies rather than a fake-small estimate.
		ref, err := ParseHFFileRef(asset.ID)
		if err != nil {
			return 0, err
		}
		return FetchHFFileSize(context.Background(), ref)
	case AssetHFDataset:
		return 0, nil
	default:
		return 0, fmt.Errorf("unsupported asset kind %s", asset.Kind)
	}
}

func formatByteSize(size int64) string {
	if size <= 0 {
		return "0B"
	}
	units := []string{"B", "KB", "MB", "GB", "TB"}
	value := float64(size)
	unit := units[0]
	for i := 1; i < len(units) && value >= 1024; i++ {
		value /= 1024
		unit = units[i]
	}
	if unit == "B" {
		return fmt.Sprintf("%d%s", size, unit)
	}
	formatted := fmt.Sprintf("%.1f", value)
	formatted = strings.TrimSuffix(formatted, ".0")
	return formatted + unit
}

var (
	cachedHostname     string
	cachedHostnameOnce gosync.Once
)

func isLocalHost(host string) bool {
	if host == "" || host == "localhost" || host == "127.0.0.1" || host == "::1" {
		return true
	}
	cachedHostnameOnce.Do(func() {
		cachedHostname, _ = os.Hostname()
	})
	return cachedHostname != "" && host == cachedHostname
}
