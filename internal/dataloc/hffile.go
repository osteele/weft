package dataloc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/agentenv"
	"github.com/osteele/weft/internal/ssh"
)

// hf-file inputs denote exactly one immutable file in a pinned Hugging Face
// MODEL repository. The wire contract is
//
//	hf-file:[ORG/]REPO@FULL_40_HEX_COMMIT/REPO_RELATIVE_PATH
//
// The revision must be a full 40-character commit hash: branches and tags can
// move, and a file input is only well-defined against an immutable revision.
// Sizing, staging, and locality all operate on the single named file — never
// on the enclosing repository — so a job that reads three SAE parameter files
// does not pull (or pay for) a multi-gigabyte repo snapshot.

// HFFileRef is the transient parsed descriptor of an hf-file asset. DataAsset
// keeps its persisted Kind+ID shape; consumers that need the components parse
// the ID with ParseHFFileRef.
type HFFileRef struct {
	RepoID   string // exact "REPO" or "ORG/REPO", without alias expansion
	Revision string // full 40-character lowercase hex commit
	Path     string // repo-relative file path
}

// hfFileRevisionPattern matches a full git commit hash. Anything shorter (a
// short SHA, a branch, a tag, "@main") is rejected: only a full commit pins an
// immutable file.
var hfFileRevisionPattern = regexp.MustCompile(`^[0-9a-fA-F]{40}$`)

// hfFileRepoSegmentPattern restricts ORG and REPO to Hugging Face repo-id
// characters. It also keeps '@' and shell metacharacters out of the repo id,
// so the repo part of a ref is unambiguous and safe to embed in scripts.
var hfFileRepoSegmentPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

// ParseHFFileRef parses and validates the ID payload of an hf-file asset ref
// ("[ORG/]REPO@<40-hex>/path", without the "hf-file:" prefix). It returns an
// actionable error for every malformed shape: callers must never silently
// degrade a recognized hf-file ref into a local path or a whole-repo download.
func ParseHFFileRef(id string) (HFFileRef, error) {
	at := strings.IndexByte(id, '@')
	if at < 0 {
		return HFFileRef{}, fmt.Errorf(
			"missing '@<full-40-hex-commit>' in HF file ref %q; expected [ORG/]REPO@<40-hex-commit>/PATH", id)
	}
	repoPart := id[:at]
	rest := id[at+1:]

	repoID, err := parseHFFileRepoID(repoPart)
	if err != nil {
		return HFFileRef{}, err
	}

	slash := strings.IndexByte(rest, '/')
	if slash < 0 {
		return HFFileRef{}, fmt.Errorf(
			"HF file ref %q is missing '/PATH' after the revision; expected [ORG/]REPO@<40-hex-commit>/PATH", id)
	}
	revPart := rest[:slash]
	if !hfFileRevisionPattern.MatchString(revPart) {
		if len(revPart) != 40 {
			return HFFileRef{}, fmt.Errorf(
				"HF file revision %q is not a full commit: file inputs require the complete 40-character hex commit hash (branches and tags can move, so they cannot pin an immutable file)", revPart)
		}
		return HFFileRef{}, fmt.Errorf(
			"HF file revision %q is not a hexadecimal commit hash", revPart)
	}

	path := rest[slash+1:]
	if err := validateHFFilePath(path); err != nil {
		return HFFileRef{}, err
	}

	return HFFileRef{
		RepoID:   repoID,
		Revision: strings.ToLower(revPart),
		Path:     path,
	}, nil
}

// parseHFFileRepoID validates a Hub ID without expanding repository aliases.
func parseHFFileRepoID(repoPart string) (string, error) {
	orgOrName, name, qualified := strings.Cut(repoPart, "/")
	// "--" separates cache namespace components; a bare ID cannot contain it.
	if !hfFileRepoSegmentPattern.MatchString(orgOrName) ||
		(!qualified && strings.Contains(orgOrName, "--")) ||
		(qualified && !hfFileRepoSegmentPattern.MatchString(name)) {
		return "", fmt.Errorf(
			"HF file ref repo %q is not a Hugging Face repo ID; expected REPO or ORG/REPO", repoPart)
	}
	return repoPart, nil
}

// validateHFFilePath rejects repo-relative paths that could escape the cache,
// carry shell/option meaning, or are not plain files: traversal segments,
// absolute paths, NUL/control characters, and a leading '-' (which a CLI would
// read as an option rather than a filename).
func validateHFFilePath(path string) error {
	if path == "" {
		return fmt.Errorf("HF file ref has an empty file path")
	}
	if strings.HasPrefix(path, "/") {
		return fmt.Errorf("HF file path %q must be repo-relative, not absolute", path)
	}
	if strings.HasSuffix(path, "/") {
		return fmt.Errorf("HF file path %q must name a file, not a directory", path)
	}
	for _, r := range path {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("HF file path %q contains control characters", path)
		}
		if r == ' ' {
			return fmt.Errorf("HF file path %q contains whitespace; exact-file inputs require whitespace-free repo-relative paths", path)
		}
		switch r {
		case '"', '\'', '\\', '`', '$':
			return fmt.Errorf("HF file path %q contains %q, which has no safe meaning in a filename", path, string(r))
		}
	}
	if strings.HasPrefix(path, "-") {
		return fmt.Errorf("HF file path %q must not start with '-' (it would be read as a command-line option)", path)
	}
	segments := strings.Split(path, "/")
	for _, seg := range segments {
		switch seg {
		case "", ".", "..":
			return fmt.Errorf("HF file path %q contains a %q path segment; repo-relative paths only", path, seg)
		}
	}
	return nil
}

// ID returns the persisted payload "[ORG/]REPO@rev/path".
func (r HFFileRef) ID() string {
	return r.RepoID + "@" + r.Revision + "/" + r.Path
}

// Ref returns the canonical full reference string.
func (r HFFileRef) Ref() string {
	return string(AssetHFFile) + ":" + r.ID()
}

// Asset returns the canonical DataAsset for this file.
func (r HFFileRef) Asset() DataAsset {
	return DataAsset{Kind: AssetHFFile, ID: r.ID()}
}

// CacheRepoDirName preserves the supplied repository's ordinary HF cache name
// ("models--REPO" or "models--ORG--REPO"), without alias expansion.
func (r HFFileRef) CacheRepoDirName() string {
	return "models--" + strings.ReplaceAll(r.RepoID, "/", "--")
}

// CacheSnapshotRelPath is the repo-cache-relative path of the materialized
// file: snapshots/<revision>/<path>, exactly where
// hf_hub_download(repo_id, filename, revision) places it and where
// hf_hub_download(..., local_files_only=True) resolves it.
func (r HFFileRef) CacheSnapshotRelPath() string {
	return "snapshots/" + r.Revision + "/" + r.Path
}

// ShellQuoteSingle single-quotes s for shell embedding. Exported because the
// bootstrap and prewarm generators in other packages embed hf-file components
// (repo, revision, path) into remote shell scripts.
func ShellQuoteSingle(s string) string {
	return "'" + ssh.EscapeForSingleQuotes(s) + "'"
}

// ParseCanonicalHFFileRef parses a full ref string ("hf-file:ORG/REPO@.../p")
// into its descriptor.
func ParseCanonicalHFFileRef(ref string) (HFFileRef, error) {
	const prefix = string(AssetHFFile) + ":"
	if !strings.HasPrefix(ref, prefix) {
		return HFFileRef{}, fmt.Errorf("ref %q does not use the %q prefix", ref, prefix)
	}
	return ParseHFFileRef(strings.TrimPrefix(ref, prefix))
}

// ===========================================================================
// Sizing: exact metadata for the pinned file only.
// ===========================================================================

// fetchHFFileSizeURL is the pinned paths-info endpoint. Requesting one path
// avoids directory pagination and does not enumerate unrelated files.
var fetchHFFileSizeURL = "https://huggingface.co/api/models/%s/paths-info/%s"

var hfFileSizeCache sync.Map // map[string]int64 keyed by canonical hf-file ID

var hfFileDiskCacheOnce sync.Once
var hfFileDiskCacheMu sync.Mutex

// hfFileDiskCachePath mirrors the model-size cache: a small JSON file under
// ~/.cache/weft so repeated campaigns do not re-hit the Hub for pinned files.
func hfFileDiskCachePath() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".cache", "weft", "hf-file-sizes.json")
}

func loadHFFileDiskCache() {
	hfFileDiskCacheOnce.Do(func() {
		path := hfFileDiskCachePath()
		if path == "" {
			return
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return
		}
		var entries map[string]int64
		if err := json.Unmarshal(data, &entries); err != nil {
			return
		}
		for k, v := range entries {
			hfFileSizeCache.LoadOrStore(k, v)
		}
	})
}

func saveHFFileDiskCache() {
	hfFileDiskCacheMu.Lock()
	defer hfFileDiskCacheMu.Unlock()

	path := hfFileDiskCachePath()
	if path == "" {
		return
	}
	entries := make(map[string]int64)
	hfFileSizeCache.Range(func(key, value any) bool {
		entries[key.(string)] = value.(int64)
		return true
	})
	data, err := json.Marshal(entries)
	if err != nil {
		return
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return
	}
	_ = os.WriteFile(path, data, 0o644)
}

// LookupCachedHFFileSize returns the cached size for a canonical hf-file ID
// without making API calls. Returns (0, false) if unknown.
func LookupCachedHFFileSize(canonicalID string) (int64, bool) {
	loadHFFileDiskCache()
	if v, ok := hfFileSizeCache.Load(canonicalID); ok {
		return v.(int64), true
	}
	return 0, false
}

// ErrHFFileNotFound is returned when the pinned repo/revision/path does not
// resolve on the Hub.
var ErrHFFileNotFound = errors.New("HF file not found in model repo")

// ErrHFFileSizeUnknown means metadata omitted a usable size. A measured zero
// is valid; a missing size must not become zero or a repository-wide estimate.
var ErrHFFileSizeUnknown = errors.New("HF file size unknown")

// FetchHFFileSize returns the selected file's byte size at its pinned revision.
// Missing size metadata remains an error, distinct from a known empty file.
func FetchHFFileSize(ctx context.Context, ref HFFileRef) (int64, error) {
	canonical, err := ParseHFFileRef(ref.ID())
	if err != nil {
		return 0, fmt.Errorf("invalid HF file ref: %w", err)
	}
	ref = canonical
	loadHFFileDiskCache()

	key := ref.ID()
	if cached, ok := hfFileSizeCache.Load(key); ok {
		return cached.(int64), nil
	}

	req, err := hfFileSizeRequest(ctx, ref)
	if err != nil {
		return 0, fmt.Errorf("build HF file metadata request for %s: %w", ref.ID(), err)
	}
	resp, err := hfHTTPClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("fetch HF file metadata for %s: %w", ref.ID(), err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized, http.StatusForbidden:
		return 0, fmt.Errorf("%w for %s; set HF_TOKEN", ErrHFAuthRequired, ref.ID())
	case http.StatusNotFound:
		return 0, fmt.Errorf("%w: %s at revision %s", ErrHFFileNotFound, ref.Path, ref.Revision)
	default:
		return 0, fmt.Errorf("HF API returned %d for file %s", resp.StatusCode, ref.ID())
	}

	type fileMetadata struct {
		Type string `json:"type"`
		Path string `json:"path"`
		Size *int64 `json:"size"`
		LFS  *struct {
			Size *int64 `json:"size"`
		} `json:"lfs"`
	}
	var entries []fileMetadata
	if err := json.NewDecoder(resp.Body).Decode(&entries); err != nil {
		return 0, fmt.Errorf("decode HF file metadata for %s: %w", ref.ID(), err)
	}
	if entries == nil {
		return 0, fmt.Errorf("%w for %s: expected a metadata array", ErrHFFileSizeUnknown, ref.ID())
	}
	for _, payload := range entries {
		if payload.Path != ref.Path {
			continue
		}
		if payload.Type == "directory" {
			return 0, fmt.Errorf("%w: %s is a directory", ErrHFFileNotFound, ref.ID())
		}
		if payload.Type != "file" {
			return 0, fmt.Errorf("HF metadata for %s has type %q, not file", ref.ID(), payload.Type)
		}
		size := payload.Size
		if payload.LFS != nil {
			size = payload.LFS.Size
		}
		if size == nil || *size < 0 {
			return 0, fmt.Errorf("%w for %s", ErrHFFileSizeUnknown, ref.ID())
		}
		hfFileSizeCache.Store(key, *size)
		saveHFFileDiskCache()
		return *size, nil
	}
	return 0, fmt.Errorf("%w: %s at revision %s", ErrHFFileNotFound, ref.Path, ref.Revision)
}

func hfFileSizeRequest(ctx context.Context, ref HFFileRef) (*http.Request, error) {
	orgOrName, name, qualified := strings.Cut(ref.RepoID, "/")
	repoID := url.PathEscape(orgOrName)
	if qualified {
		repoID += "/" + url.PathEscape(name)
	}
	raw := fmt.Sprintf(fetchHFFileSizeURL, repoID, url.PathEscape(ref.Revision))
	form := url.Values{"paths": {ref.Path}, "expand": {"false"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, raw, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if token := os.Getenv("HF_TOKEN"); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return req, nil
}

// prefetchHFFileSizes resolves pinned-file sizes in parallel, mirroring
// PrefetchInputSizes' model behavior.
func prefetchHFFileSizes(refs []HFFileRef, done func()) {
	if len(refs) == 0 {
		return
	}
	var wg sync.WaitGroup
	for _, ref := range refs {
		wg.Add(1)
		go func(r HFFileRef) {
			defer wg.Done()
			_, _ = FetchHFFileSize(context.Background(), r)
			if done != nil {
				done()
			}
		}(ref)
	}
	wg.Wait()
	saveHFFileDiskCache()
}

// ===========================================================================
// Locality/readiness: verify the exact pinned file in the ordinary cache.
// ===========================================================================

// HFFilePresence is the verified on-host state of one pinned file.
type HFFilePresence struct {
	Present   bool   // ok: the exact pinned file is present on the host
	SizeBytes int64  // meaningful when Present; zero is a known empty file
	Path      string // absolute snapshot path of the verified file, when present
	Status    string // ok | absent | partial | unreadable
}

// hfFilePresenceShellCommand checks the exact snapshot file, following the
// cache symlink and reading its target size on both macOS and Linux.
func hfFilePresenceShellCommand(ref HFFileRef) string {
	repoDirQuoted := ShellQuoteSingle(ref.CacheRepoDirName())
	relQuoted := ShellQuoteSingle(ref.CacheSnapshotRelPath())
	return ResolveHFCacheDirShellVar() + `
_f="$_hf_cache"/` + repoDirQuoted + `/` + relQuoted + `
python3 - "$_f" <<'PY'
import os, stat, sys
path = os.path.abspath(sys.argv[1])
try:
    info = os.stat(path)
except FileNotFoundError:
    print("ABSENT -")
except OSError:
    print("UNREADABLE -")
else:
    if not stat.S_ISREG(info.st_mode) or not os.access(path, os.R_OK):
        print("UNREADABLE -")
    elif os.path.realpath(path).endswith(".incomplete"):
        print("PARTIAL -")
    else:
        print("PRESENT", info.st_size, path)
PY`
}

// parseHFFilePresenceOutput parses the presence command's single status line.
func parseHFFilePresenceOutput(stdout string) (HFFilePresence, error) {
	for _, line := range strings.Split(stdout, "\n") {
		fields := strings.SplitN(strings.TrimSpace(line), " ", 3)
		switch fields[0] {
		case "PRESENT":
			if len(fields) != 3 || fields[2] == "" {
				return HFFilePresence{}, fmt.Errorf("malformed HF file presence output %q", strings.TrimSpace(line))
			}
			size, perr := strconv.ParseInt(fields[1], 10, 64)
			if perr != nil || size < 0 {
				return HFFilePresence{}, fmt.Errorf("malformed size in HF file presence output %q", strings.TrimSpace(line))
			}
			return HFFilePresence{Present: true, SizeBytes: size, Path: fields[2], Status: "ok"}, nil
		case "ABSENT", "PARTIAL", "UNREADABLE":
			return HFFilePresence{Present: false, Status: strings.ToLower(fields[0])}, nil
		}
	}
	return HFFilePresence{}, fmt.Errorf("unrecognized HF file presence output %q", strings.TrimSpace(stdout))
}

// VerifyHFFileOnHost runs the exact-file presence check on host. A returned
// error means the check could not run (host unreachable, cache dir unreadable
// by the scan user); it never means "absent".
func VerifyHFFileOnHost(ctx context.Context, host string, ref HFFileRef) (HFFilePresence, error) {
	stdout, stderr, err := hostCommandRunner(ctx, host, hfFilePresenceShellCommand(ref))
	if err != nil {
		return HFFilePresence{}, classifyScanError("verify HF file", host, stderr, err)
	}
	presence, err := parseHFFilePresenceOutput(stdout)
	if err != nil {
		return HFFilePresence{}, fmt.Errorf("verify HF file on %s: %w", host, err)
	}
	return presence, nil
}

// ===========================================================================
// Staging: exactly one hf_hub_download, never a repository snapshot.
// ===========================================================================
// A file download proves only its selected path, not repository completeness.
// The scope marker records "only exact-file staging happened here": hfscan
// reports a marked repo as file-only, which is not whole-repository
// readiness. Exact-file staging writes it only when it creates the repo
// cache entry — a repo directory that already holds snapshots/ without the
// marker was staged whole, and its broad readiness must survive exact-file
// staging, including staging a file from another cached revision. An
// existing marker is preserved untouched: a file-only cache (snapshots/
// notwithstanding) is never whole-repository evidence, and only successful
// whole-repository staging, which removes the marker after its downloader
// succeeds, can establish broad readiness for such a cache.
const hfFileOnlyMarker = ".weft-hf-file-only"

const hfFileDownloadPython = `import os, sys
from huggingface_hub import hf_hub_download
from huggingface_hub.constants import HF_HUB_CACHE
repo = os.path.join(HF_HUB_CACHE, "models--" + sys.argv[1].replace("/", "--"))
os.makedirs(repo, exist_ok=True)
marker = os.path.join(repo, "` + hfFileOnlyMarker + `")
# Write the file-only scope marker only when this staging creates the repo
# cache entry. A repo directory that already holds snapshots and no marker
# is whole-repository evidence, so writing the marker unconditionally would
# demote a ready full cache — including a full cache of another revision —
# to file-only after a single hf-file stage. An existing marker stays: a
# file-only cache never becomes whole-repository evidence, and only a
# successful whole-repository download (which removes the marker) can
# establish broad readiness for it.
if not os.path.exists(marker) and not os.path.isdir(os.path.join(repo, "snapshots")):
    with open(marker, "a"):
        pass
sys.stdout.write(hf_hub_download(repo_id=sys.argv[1], filename=sys.argv[2], revision=sys.argv[3]) or "")
`

// The staging SDK belongs to Weft, not the submitted project's environment.
// uv can supply it without modifying an externally managed system Python.
const hfFilePythonShell = `_weft_hf_file_python() {
  if python3 -c 'import huggingface_hub' >/dev/null 2>&1; then
    python3 "$@"
    return
  fi
  if command -v uv >/dev/null 2>&1; then
    env -u UV_INDEX_URL -u UV_EXTRA_INDEX_URL -u UV_PROJECT_ENVIRONMENT -u VIRTUAL_ENV \
      uv run --no-config --no-project --python python3 --with 'huggingface-hub[hf_xet]' python3 "$@"
    return
  fi
  if ! python3 -m pip install --user --quiet 'huggingface-hub[hf_xet]' >&2 ||
     ! python3 -c 'import huggingface_hub' >/dev/null 2>&1; then
    echo 'weft: exact-file HF staging needs uv or python3 with huggingface_hub; system SDK installation failed' >&2
    return 127
  fi
  python3 "$@"
}
`

// buildHFFileDownloadCommand renders the detached remote script that stages
// exactly the pinned filename at the pinned revision into the ordinary HF
// cache layout via hf_hub_download(repo_id, filename, revision) — the same
// entry point hf_hub_download(..., local_files_only=True) reads later. There
// is deliberately no snapshot_download, no repo-wide CLI fallback, and no
// experiment-body execution for this kind: only the requested file may land
// on disk.
//
// The wrapper is the same watchdog shape as the whole-repo path: the download
// runs in a background subshell whose progress is the growth of the repo's
// cache directory, so a wedged transfer exits hfStallExitCode with a lock
// diagnostic instead of hanging forever.
func buildHFFileDownloadCommand(ref HFFileRef) (string, map[string]string, error) {
	if _, err := ParseHFFileRef(ref.ID()); err != nil {
		return "", nil, fmt.Errorf("invalid HF file ref: %w", err)
	}
	repoQuoted := ShellQuoteSingle(ref.RepoID)
	filenameQuoted := ShellQuoteSingle(ref.Path)
	revisionQuoted := ShellQuoteSingle(ref.Revision)

	var secretEnv map[string]string
	var tokenFallback string
	if token := localHFToken(); token != "" {
		secretEnv = map[string]string{"HF_TOKEN": token}
	} else {
		tokenFallback = "if [ -f \"$HOME/.cache/huggingface/token\" ] && [ -z \"${HF_TOKEN:-}\" ]; then " +
			"export HF_TOKEN=$(tr -d '\\n' < \"$HOME/.cache/huggingface/token\"); fi"
	}

	repoDirQuoted := ShellQuoteSingle(ref.CacheRepoDirName())
	stallPrintf := fmt.Sprintf(
		`printf 'weft data fetch stall: no download progress for %%s for file %%s; killed the download. Another process may hold the HF cache lock under %%s; remove stale locks or kill the holder before retrying.\n' '%s' %s "$_lock_dir" >&2`,
		hfStallWindowHuman(hfDownloadStallTimeout), filenameQuoted)
	// Rendered here so %-characters in the ref ID stay printf data, never verbs.
	missingPrintf := fmt.Sprintf(
		`printf 'weft: hf_hub_download returned no readable file for %%s (got: %%s)\n' %s "${_staged:-<empty>}" >&2; exit 1; fi; `,
		ShellQuoteSingle(ref.ID()))

	// Managed staging may contact the Hub even when the job itself runs
	// offline: the toggles are scoped to this staging subshell only, mirroring
	// the agent prewarm env. Credentials arrive via the 0600 secrets file (or
	// the host's own cached token); proxy env is inherited untouched.
	body := hfFilePythonShell +
		"export HF_HUB_OFFLINE=0 TRANSFORMERS_OFFLINE=0 HF_DATASETS_OFFLINE=0; " +
		"_staged=$(_weft_hf_file_python -c " + ShellQuoteSingle(hfFileDownloadPython) + " " +
		repoQuoted + " " + filenameQuoted + " " + revisionQuoted + ") || exit $?; " +
		"if [ -z \"$_staged\" ] || [ ! -f \"$_staged\" ] || [ ! -r \"$_staged\" ]; then " +
		missingPrintf +
		"echo \"staged: $_staged\""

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

// HFFileDownloadShellFunc returns the shell helper shared by the cloud
// bootstrap script and the agent's input prewarm. It stages one pinned file
// via hf_hub_download and verifies the materialized path before reporting it;
// there is no snapshot_download or CLI whole-repo fallback on this path.
func HFFileDownloadShellFunc() string {
	var b strings.Builder
	b.WriteString(hfFilePythonShell)
	b.WriteString("hf_file_download() {\n")
	b.WriteString("  _repo=\"$1\"; _filename=\"$2\"; _revision=\"$3\"\n")
	b.WriteString("  _staged=$(HF_HUB_OFFLINE=0 TRANSFORMERS_OFFLINE=0 HF_DATASETS_OFFLINE=0 \\\n")
	b.WriteString("    _weft_hf_file_python -c " + ShellQuoteSingle(hfFileDownloadPython) + " \"$_repo\" \"$_filename\" \"$_revision\") || return $?\n")
	b.WriteString("  if [ -z \"$_staged\" ] || [ ! -f \"$_staged\" ] || [ ! -r \"$_staged\" ]; then\n")
	b.WriteString("    echo \"weft: hf_hub_download returned no readable file for $_repo@$_revision/$_filename (got: ${_staged:-<empty>})\" >&2\n")
	b.WriteString("    return 1\n")
	b.WriteString("  fi\n")
	b.WriteString("  echo \"$_staged\"\n")
	b.WriteString("}\n")
	return b.String()
}

// downloadHFFileToHost stages one pinned file on host and returns its verified
// inventory entry. Readiness is recorded only after the exact
// revision/file has been verified on disk: a failed or partial download never
// marks the input present, and a broad repo cache entry never certifies it.
// runID is the caller-owned identity of the detached run (see
// DownloadAssetToHost).
func downloadHFFileToHost(ctx context.Context, host string, asset DataAsset, runID string) (HostDataEntry, error) {
	ref, err := ParseHFFileRef(asset.ID)
	if err != nil {
		return HostDataEntry{}, fmt.Errorf("invalid HF file input %s: %w", asset.Ref(), err)
	}
	asset = ref.Asset() // identity is the canonical form everywhere downstream

	if presence, err := VerifyHFFileOnHost(ctx, host, ref); err != nil {
		// The pre-check could not run; the download attempt below surfaces
		// the real host/network error rather than a guess.
		slog.Debug("HF exact-file pre-check failed; attempting download", "asset", asset, "host", host, "error", err)
	} else if presence.Present {
		return hfFileHostDataEntry(host, ref, presence), nil
	}

	if err := checkHFCacheFreeSpace(ctx, host, asset); err != nil {
		return HostDataEntry{}, err
	}
	cmd, secretEnv, err := buildHFFileDownloadCommand(ref)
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

	entry, err := inventoryEntryIfReady(ctx, host, asset)
	if err != nil {
		return HostDataEntry{}, &remoteRunUnconfirmed{cause: err}
	}
	return entry, nil
}

func hfFileHostDataEntry(host string, ref HFFileRef, presence HFFilePresence) HostDataEntry {
	return HostDataEntry{
		Host:      host,
		Asset:     ref.Asset(),
		Path:      presence.Path,
		SizeBytes: presence.SizeBytes,
		LastSeen:  time.Now().UTC().Truncate(time.Second),
	}
}
