package sync

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	gosync "sync"
	"syscall"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/ssh"
)

// rsyncConnectTimeout governs ssh connection establishment for rsync. Longer
// than per-command pool timeouts because rsync sessions tolerate more latency
// (bulk transfer over potentially-slow links).
const rsyncConnectTimeout = 15 * time.Second

func outboundRsyncArchiveArgs() []string {
	return []string{"-az", "--no-owner", "--no-group"}
}

// ErrSourceSyncTimeout marks a source-sync rsync that the context deadline
// killed rather than one that failed cleanly. It lets dispatch callers tell a
// wedged host (rsync hangs on an unresponsive working dir — e.g. a stuck
// hard-NFS mount — and is SIGKILL'd) apart from a transient rsync error, so
// they can back off and re-place instead of hammering the host every tick.
var ErrSourceSyncTimeout = errors.New("source sync timed out")

// SyncFunc is the function signature for syncing sources to a remote host.
// Tests can replace it with SetSyncFunc to avoid spawning rsync processes.
type SyncFunc func(host, localDir, remoteDir string, excludes []string) error

var (
	syncFunc          SyncFunc = defaultSyncFunc
	extraPathSyncFunc SyncFunc = defaultExtraPathSyncFunc
	syncFuncDefault   bool     = true
)

// SetSyncFunc replaces the sync execution function.
// Returns a cleanup function that restores the original.
func SetSyncFunc(fn SyncFunc) func() {
	original := syncFunc
	originalExtraPath := extraPathSyncFunc
	originalDefault := syncFuncDefault
	syncFunc = fn
	extraPathSyncFunc = fn
	syncFuncDefault = false
	return func() {
		syncFunc = original
		extraPathSyncFunc = originalExtraPath
		syncFuncDefault = originalDefault
	}
}

// DefaultExcludes returns the hardcoded rsync exclude patterns for source syncing.
// These cover common build artifacts, caches, and tool-specific directories.
func DefaultExcludes() []string {
	return []string{
		// VCS
		".git", ".jj",
		// Python environments and caches
		".venv", "venv", ".conda", ".direnv", ".pixi",
		// Go build caches
		".gocache", ".gomodcache",
		"__pycache__", ".ruff_cache", ".pyright", ".uv", ".uv-cache",
		".mypy_cache", ".pytest_cache",
		"*.pyc",
		// Python build artifacts
		"*.egg-info", "*.egg", "*.whl", "dist",
		// macOS
		".DS_Store", "._*",
		// JS/TS
		"node_modules",
		// C/C++ build
		"build", "cmake-build-*", ".ccache", ".cmake",
		// Coverage and notebooks
		".coverage", "htmlcov", ".ipynb_checkpoints",
		// Generic build outputs
		"out", "target", "bin", "*.so", "cache", ".cache",
		// Job output directories (created by running jobs, not source files)
		"output", "outputs",
		// Editor and tool configs
		".vscode", ".claude", ".env",
		// AI/dev guidance files
		"CLAUDE.md", "AGENTS.md", "WARP.md",
		// Weft project config
		".weft.toml", ".weft.yaml",
		// Per-job source-provenance markers (written by the dispatcher on
		// the remote host; never present in the local tree). Excluding them
		// keeps rsync --delete from removing other queued jobs' markers
		// when this job's sync runs into a shared working dir.
		".weft-source.sha256", ".weft-source.*.sha256",
	}
}

// gitignoreFilters returns rsync --filter directives that make rsync respect
// git exclusion rules (.gitignore, .git/info/exclude, global gitignore) plus
// weft's own .weftignore.
// The returned slice contains interleaved flag/value pairs ready to append
// to an rsync args slice.
func gitignoreFilters(localDir string) []string {
	var filters []string

	// Per-directory .gitignore and .weftignore files (dir-merge rule: applied
	// in each subdirectory)
	filters = append(filters, "--filter", ":- .gitignore")
	filters = append(filters, "--filter", ":- .weftignore")

	// Repo-level .git/info/exclude (only if .git/ exists)
	excludeFile := filepath.Join(localDir, ".git", "info", "exclude")
	if _, err := os.Stat(excludeFile); err == nil {
		filters = append(filters, "--filter", ".- "+excludeFile)
	}

	// Global gitignore
	if globalIgnore := globalGitIgnorePath(); globalIgnore != "" {
		filters = append(filters, "--filter", ".- "+globalIgnore)
	}

	return filters
}

var (
	globalGitIgnoreOnce  gosync.Once
	globalGitIgnoreValue string
)

// globalGitIgnorePath returns the absolute path to the user's global gitignore
// file, or "" if none exists or git is not installed. The result is cached
// since the global gitignore path is constant for the process lifetime.
func globalGitIgnorePath() string {
	globalGitIgnoreOnce.Do(func() {
		globalGitIgnoreValue = resolveGlobalGitIgnorePath()
	})
	return globalGitIgnoreValue
}

func resolveGlobalGitIgnorePath() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}

	if out, err := exec.Command("git", "config", "--global", "core.excludesFile").Output(); err == nil {
		p := strings.TrimSpace(string(out))
		if p != "" {
			p = ExpandTildeDir(p)
			if p != "" {
				if _, err := os.Stat(p); err == nil {
					return p
				}
			}
		}
	}

	// Fallback: XDG default location
	defaultPath := filepath.Join(home, ".config", "git", "ignore")
	if _, err := os.Stat(defaultPath); err == nil {
		return defaultPath
	}
	return ""
}

// rsyncSrcDst returns the source and destination arguments for rsync,
// ensuring trailing slashes so rsync syncs contents, not the directory itself.
func rsyncSrcDst(host, localDir, remoteDir string) (src, dst string) {
	src = strings.TrimRight(localDir, "/") + "/"
	dst = ssh.RsyncTarget(host) + ":" + strings.TrimRight(remoteDir, "/") + "/"
	return
}

// BuildRsyncArgs constructs the rsync argument list for syncing sources to a remote host.
// host is the SSH hostname, localDir is an absolute local path (with trailing slash added),
// remoteDir may contain ~ (rsync expands it on the remote side).
func BuildRsyncArgs(host, localDir, remoteDir string, excludes []string) []string {
	return BuildRsyncArgsWithOptions(host, localDir, remoteDir, excludes, true)
}

// BuildRsyncArgsWithOptions constructs rsync arguments with an optional --delete.
func BuildRsyncArgsWithOptions(host, localDir, remoteDir string, excludes []string, delete bool) []string {
	args := append(outboundRsyncArchiveArgs(), "-e", ssh.BatchModeRsyncCommandForHost(host, rsyncConnectTimeout))
	if delete {
		args = append(args, "--delete")
	}
	if excludes != nil {
		args = append(args, gitignoreFilters(localDir)...)
	}
	for _, pattern := range excludes {
		args = append(args, "--exclude", pattern)
	}
	src, dst := rsyncSrcDst(host, localDir, remoteDir)
	args = append(args, src, dst)
	return args
}

// sourceExcludes returns DefaultExcludes plus .gitignore patterns and any
// project-specific output dirs.
func sourceExcludes(localDir string) []string {
	excludes := DefaultExcludes()
	if cfg, err := config.Load(); err == nil {
		for _, pattern := range cfg.SourceExcludeDirs() {
			if !slices.Contains(excludes, pattern) {
				excludes = append(excludes, pattern)
			}
		}
	}
	for _, dir := range config.ProjectExcludeDirs(localDir) {
		dir = strings.TrimSuffix(dir, "/")
		if dir != "" && !slices.Contains(excludes, dir) {
			excludes = append(excludes, dir)
		}
	}
	for _, dir := range config.ProjectOutputDirs(localDir) {
		dir = strings.TrimSuffix(dir, "/")
		if !slices.Contains(excludes, dir) {
			excludes = append(excludes, dir)
		}
	}
	for _, pattern := range parseGitignorePatterns(localDir) {
		if !slices.Contains(excludes, pattern) {
			excludes = append(excludes, pattern)
		}
	}
	for _, pattern := range parseWeftignorePatterns(localDir) {
		if !slices.Contains(excludes, pattern) {
			excludes = append(excludes, pattern)
		}
	}
	return excludes
}

// parseGitignorePatterns reads the .gitignore file in localDir and returns
// patterns compatible with shouldExclude (basename glob patterns).
func parseGitignorePatterns(localDir string) []string {
	return parseIgnoreFilePatterns(localDir, ".gitignore")
}

// parseWeftignorePatterns reads the .weftignore file in localDir. It is the
// weft-only counterpart to .gitignore: a tree that must ship to git but not to
// a job (a large fixture corpus, a checked-in model) is excluded here without
// changing what git tracks.
func parseWeftignorePatterns(localDir string) []string {
	return parseIgnoreFilePatterns(localDir, ".weftignore")
}

// parseIgnoreFilePatterns reads an ignore file in localDir and returns
// patterns compatible with shouldExclude. A pattern without a slash is a
// basename glob matched at any depth. A pattern with a slash is anchored to
// localDir, as in .gitignore, and is returned with a leading "/" — the form
// rsync also reads as anchored to the transfer root. Negation patterns,
// patterns using "**", and comments are skipped.
func parseIgnoreFilePatterns(localDir, name string) []string {
	data, err := os.ReadFile(filepath.Join(localDir, name))
	if err != nil {
		return nil
	}
	var patterns []string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		// Skip negation patterns (e.g. "!important.txt")
		if strings.HasPrefix(line, "!") {
			continue
		}
		// Strip trailing slash (directory indicator) — shouldExclude
		// matches against path components regardless
		line = strings.TrimSuffix(line, "/")
		if line == "" {
			continue
		}
		if strings.Contains(line, "/") {
			// filepath.Match has no "**", so such a pattern cannot be
			// matched faithfully.
			if strings.Contains(line, "**") {
				continue
			}
			line = "/" + strings.TrimPrefix(line, "/")
		}
		patterns = append(patterns, line)
	}
	return patterns
}

// SyncSources rsyncs localDir to host:remoteDir with standard excludes.
// localDir is an absolute local path. remoteDir may contain ~ (rsync expands it).
//
// rsync reads live source on the local side, so the transfer runs under an
// active read publication-use hold bound to jobID (0 for unbound work). A held
// matching fence refuses before any byte is read.
func SyncSources(ctx context.Context, database *sql.DB, host, localDir, remoteDir string, jobID int64) error {
	origin, err := PublicationOriginForDir(localDir)
	if err != nil {
		return err
	}
	return withPublicationUses(ctx, database, PublicationUseKindRead, []int64{jobID}, []PublicationOrigin{origin}, func() error {
		return syncSourcesOnce(host, localDir, remoteDir)
	})
}

// syncSourcesOnce performs one rsync pass. It runs only under an active read
// hold acquired by the caller.
func syncSourcesOnce(host, localDir, remoteDir string) error {
	excludes := sourceExcludes(localDir)
	start := time.Now()
	err := syncFunc(host, localDir, remoteDir, excludes)
	dur := time.Since(start)
	oplog.Log("sync.sources",
		oplog.WithHost(host),
		oplog.WithDuration(dur),
		oplog.WithDetailf("%s -> %s", localDir, remoteDir),
		oplog.WithError(err),
	)
	return err
}

// SyncSourcesWithTimeout rsyncs localDir to host:remoteDir with the supplied
// process timeout. This is used by background host syncs that can afford longer
// source transfers than interactive commands.
func SyncSourcesWithTimeout(ctx context.Context, database *sql.DB, host, localDir, remoteDir string, timeout time.Duration, jobID int64) error {
	if timeout <= 0 {
		timeout = rsyncTimeout
	}
	origin, err := PublicationOriginForDir(localDir)
	if err != nil {
		return err
	}
	return withPublicationUses(ctx, database, PublicationUseKindRead, []int64{jobID}, []PublicationOrigin{origin}, func() error {
		return syncSourcesOnceWithTimeout(host, localDir, remoteDir, timeout)
	})
}

// syncSourcesOnceWithTimeout performs one rsync pass with a process timeout.
// It runs only under an active read hold acquired by the caller.
func syncSourcesOnceWithTimeout(host, localDir, remoteDir string, timeout time.Duration) error {
	excludes := sourceExcludes(localDir)
	start := time.Now()
	var err error
	if syncFuncDefault {
		err = defaultSyncFuncWithDeleteAndTimeout(host, localDir, remoteDir, excludes, true, timeout)
	} else {
		err = syncFunc(host, localDir, remoteDir, excludes)
	}
	dur := time.Since(start)
	oplog.Log("sync.sources",
		oplog.WithHost(host),
		oplog.WithDuration(dur),
		oplog.WithDetailf("%s -> %s", localDir, remoteDir),
		oplog.WithError(err),
	)
	return err
}

// BuildExtraPathRsyncArgs constructs rsync arguments for syncing an extra path
// to a remote host. Unlike BuildRsyncArgs, this does NOT use --delete since the
// remote directory may contain content from other sources.
func BuildExtraPathRsyncArgs(host, localDir, remoteDir string) []string {
	args := append(outboundRsyncArchiveArgs(), "-e", ssh.BatchModeRsyncCommandForHost(host, rsyncConnectTimeout))
	src, dst := rsyncPathSrcDst(host, localDir, remoteDir, localPathIsDir(localDir))
	args = append(args, src, dst)
	return args
}

func rsyncPathSrcDst(host, localPath, remotePath string, isDir bool) (src, dst string) {
	if isDir {
		return rsyncSrcDst(host, localPath, remotePath)
	}
	src = strings.TrimRight(localPath, "/")
	dst = ssh.RsyncTarget(host) + ":" + strings.TrimRight(remotePath, "/")
	return src, dst
}

func localPathIsDir(localPath string) bool {
	info, err := os.Stat(localPath)
	if err != nil {
		return true
	}
	return info.IsDir()
}

// SyncExtraPaths rsyncs a list of local paths to the same paths on a remote host.
// Paths may use ~ (expanded locally via os.UserHomeDir). Each path is synced
// independently. Unlike SyncSources, --delete is NOT used since the remote
// directory may contain content from other sources.
//
// Each path is a positively known external read scope: a read hold naming the
// resolved regular file is acquired before its rsync, and a path that cannot
// be inspected fails closed rather than syncing unowned.
func SyncExtraPaths(ctx context.Context, database *sql.DB, host string, paths []string, jobID int64) error {
	if len(paths) == 0 {
		return nil
	}

	home, err := os.UserHomeDir()
	if err != nil {
		return fmt.Errorf("resolve home dir: %w", err)
	}

	for _, p := range paths {
		localPath := p
		remotePath := p

		// Expand ~ in local path
		if strings.HasPrefix(localPath, "~/") {
			localPath = filepath.Join(home, localPath[2:])
		}

		origin, err := PublicationOriginForFile(localPath)
		if err != nil {
			return err
		}
		err = withPublicationUses(ctx, database, PublicationUseKindRead, []int64{jobID}, []PublicationOrigin{origin}, func() error {
			start := time.Now()
			syncErr := extraPathSyncFunc(host, localPath, remotePath, nil)
			oplog.Log("sync.extra_path",
				oplog.WithHost(host),
				oplog.WithDuration(time.Since(start)),
				oplog.WithDetail(p),
				oplog.WithError(syncErr),
			)
			return syncErr
		})
		if err != nil {
			return fmt.Errorf("rsync extra path %s to %s: %w", p, host, err)
		}
	}
	return nil
}

// SyncLocalInputOverlays rsyncs declared local: inputs into the remote working
// directory. Each overlay is a positively known external read scope: a file
// overlay holds its own file scope, a directory overlay holds its own
// directory-wide scope, each acquired before that overlay's rsync.
func SyncLocalInputOverlays(ctx context.Context, database *sql.DB, host, remoteDir string, overlays []LocalOverlay, jobID int64) error {
	for _, overlay := range overlays {
		remotePath := path.Join(strings.TrimRight(remoteDir, "/"), filepath.ToSlash(overlay.Rel))
		origin, err := publicationOriginForOverlay(overlay)
		if err != nil {
			return err
		}
		err = withPublicationUses(ctx, database, PublicationUseKindRead, []int64{jobID}, []PublicationOrigin{origin}, func() error {
			start := time.Now()
			syncErr := extraPathSyncFunc(host, overlay.Abs, remotePath, nil)
			oplog.Log("sync.local_input",
				oplog.WithHost(host),
				oplog.WithDuration(time.Since(start)),
				oplog.WithDetailf("%s -> %s", overlay.Input, remotePath),
				oplog.WithError(syncErr),
			)
			return syncErr
		})
		if err != nil {
			return fmt.Errorf("rsync local input %s to %s: %w", overlay.Input, host, err)
		}
	}
	return nil
}

func defaultSyncFunc(host, localDir, remoteDir string, excludes []string) error {
	return defaultSyncFuncWithDelete(host, localDir, remoteDir, excludes, true)
}

func defaultExtraPathSyncFunc(host, localDir, remoteDir string, excludes []string) error {
	if !localPathIsDir(localDir) {
		if err := ensureRemoteParentDir(host, remoteDir); err != nil {
			return err
		}
	}
	return defaultExtraPathSyncFuncWithTimeout(host, localDir, remoteDir, extraPathRsyncTimeout)
}

func defaultExtraPathSyncFuncWithTimeout(host, localDir, remoteDir string, timeout time.Duration) error {
	args := BuildExtraPathRsyncArgs(host, localDir, remoteDir)

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	msg, err := runCommandWithTimeout(ctx, "rsync", args, outputStderr)
	if err != nil {
		msg = strings.TrimSpace(msg)
		if isIgnorableRsyncError(err, msg) {
			return nil
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			if msg != "" {
				return fmt.Errorf("rsync to %s:%s timed out after %s: %s: %v: %w", host, remoteDir, timeout, msg, err, ErrSourceSyncTimeout)
			}
			return fmt.Errorf("rsync to %s:%s timed out after %s: %v: %w", host, remoteDir, timeout, err, ErrSourceSyncTimeout)
		}
		if msg != "" {
			return fmt.Errorf("rsync to %s:%s: %s: %w", host, remoteDir, msg, err)
		}
		return fmt.Errorf("rsync to %s:%s: %w", host, remoteDir, err)
	}
	return nil
}

func ensureRemoteParentDir(host, remotePath string) error {
	parent := path.Dir(strings.TrimRight(remotePath, "/"))
	if parent == "." || parent == "" {
		return nil
	}
	_, stderr, err := ssh.Run(host, "mkdir -p "+quoteRemotePath(parent))
	if err != nil {
		detail := strings.TrimSpace(stderr)
		if detail != "" {
			return fmt.Errorf("create remote parent %s on %s: %s: %w", parent, host, detail, err)
		}
		return fmt.Errorf("create remote parent %s on %s: %w", parent, host, err)
	}
	return nil
}

func quoteRemotePath(p string) string {
	if p == "~" {
		return "~"
	}
	if strings.HasPrefix(p, "~/") {
		return "~/" + singleQuoteRemote(p[2:])
	}
	return singleQuoteRemote(p)
}

func singleQuoteRemote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func defaultSyncFuncWithDelete(host, localDir, remoteDir string, excludes []string, delete bool) error {
	return defaultSyncFuncWithDeleteAndTimeout(host, localDir, remoteDir, excludes, delete, rsyncTimeout)
}

func defaultSyncFuncWithDeleteAndTimeout(host, localDir, remoteDir string, excludes []string, delete bool, timeout time.Duration) error {
	var args []string
	if excludes != nil {
		args = BuildRsyncArgsWithOptions(host, localDir, remoteDir, excludes, delete)
	} else {
		args = BuildRsyncArgsWithOptions(host, localDir, remoteDir, nil, delete)
	}

	// Use a timeout so a slow or unresponsive host doesn't block the caller
	// indefinitely. Rsync's own --timeout covers data stalls but not initial
	// SSH connection hangs, so we use a context deadline for the whole process.
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	msg, err := runCommandWithTimeout(ctx, "rsync", args, outputStderr)
	if err != nil {
		msg = strings.TrimSpace(msg)
		if isIgnorableRsyncError(err, msg) {
			return nil
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			if msg != "" {
				return fmt.Errorf("rsync to %s:%s timed out after %s: %s: %v: %w", host, remoteDir, timeout, msg, err, ErrSourceSyncTimeout)
			}
			return fmt.Errorf("rsync to %s:%s timed out after %s: %v: %w", host, remoteDir, timeout, err, ErrSourceSyncTimeout)
		}
		if msg != "" {
			return fmt.Errorf("rsync to %s:%s: %s: %w", host, remoteDir, msg, err)
		}
		return fmt.Errorf("rsync to %s:%s: %w", host, remoteDir, err)
	}
	return nil
}

func isIgnorableRsyncError(err error, stderr string) bool {
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		return false
	}
	if exitErr.ExitCode() != 24 {
		return false
	}

	lower := strings.ToLower(stderr)
	return strings.Contains(lower, "file has vanished") ||
		strings.Contains(lower, "vanished before they could be transferred")
}

// SyncTree rsyncs a directory tree to a remote host. The local snapshot is
// assumed to already contain the desired contents, so no exclude rules apply.
func SyncTree(host, localDir, remoteDir string, delete bool) error {
	start := time.Now()
	err := defaultSyncFuncWithDelete(host, localDir, remoteDir, nil, delete)
	oplog.Log("sync.tree",
		oplog.WithHost(host),
		oplog.WithDuration(time.Since(start)),
		oplog.WithDetailf("%s -> %s delete=%t", localDir, remoteDir, delete),
		oplog.WithError(err),
	)
	return err
}

// SyncFile copies a single file to a remote path on the target host.
func SyncFile(host, localPath, remotePath string) error {
	args := append(outboundRsyncArchiveArgs(), "-e", ssh.BatchModeRsyncCommandForHost(host, rsyncConnectTimeout), localPath, ssh.RsyncTarget(host)+":"+remotePath)

	ctx, cancel := context.WithTimeout(context.Background(), rsyncTimeout)
	defer cancel()

	start := time.Now()
	_, err := runCommandWithTimeout(ctx, "rsync", args, outputStderr)
	oplog.Log("sync.file",
		oplog.WithHost(host),
		oplog.WithDuration(time.Since(start)),
		oplog.WithDetailf("%s -> %s", localPath, remotePath),
		oplog.WithError(err),
	)
	if err != nil {
		return fmt.Errorf("rsync file to %s:%s: %w", host, remotePath, err)
	}
	return nil
}

// rsyncTimeout is the maximum time to wait for a single rsync operation.
// This prevents indefinite hangs when the remote host is unresponsive.
const rsyncTimeout = 30 * time.Second

// extraPathRsyncTimeout is longer because local: inputs can intentionally name
// data directories that are excluded from normal source sync.
const extraPathRsyncTimeout = 10 * time.Minute

// SyncSourcesWithSSH rsyncs localDir to a remote host with a custom SSH command.
// sshCmd is the full SSH command string (e.g., "ssh -p 12345 -o StrictHostKeyChecking=no").
// target is "user@host". remoteDir is the destination directory.
//
// Like every other rsync of live source, the transfer runs under an active
// read publication-use hold bound to jobID (0 for unbound work).
func SyncSourcesWithSSH(ctx context.Context, database *sql.DB, target, localDir, remoteDir, sshCmd string, jobID int64) error {
	origin, err := PublicationOriginForDir(localDir)
	if err != nil {
		return err
	}
	return withPublicationUses(ctx, database, PublicationUseKindRead, []int64{jobID}, []PublicationOrigin{origin}, func() error {
		return syncSourcesWithSSHOnce(target, localDir, remoteDir, sshCmd)
	})
}

// syncSourcesWithSSHOnce performs one custom-SSH rsync pass. It runs only
// under an active read hold acquired by the caller.
func syncSourcesWithSSHOnce(target, localDir, remoteDir, sshCmd string) error {
	excludes := sourceExcludes(localDir)

	args := append(outboundRsyncArchiveArgs(), "--delete", "-e", sshCmd)
	args = append(args, gitignoreFilters(localDir)...)
	for _, pattern := range excludes {
		args = append(args, "--exclude", pattern)
	}
	src := strings.TrimRight(localDir, "/") + "/"
	dst := target + ":" + strings.TrimRight(remoteDir, "/") + "/"
	args = append(args, src, dst)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	start := time.Now()
	out, err := runCommandWithTimeout(ctx, "rsync", args, outputCombined)
	dur := time.Since(start)
	oplog.Log("sync.sources_ssh",
		oplog.WithHost(target),
		oplog.WithDuration(dur),
		oplog.WithDetailf("%s -> %s", localDir, remoteDir),
		oplog.WithError(err),
	)
	if err != nil {
		return fmt.Errorf("rsync to %s:%s: %w\n%s", target, remoteDir, err, strings.TrimSpace(out))
	}
	return nil
}

type commandOutputMode int

const (
	outputStderr commandOutputMode = iota
	outputCombined
)

func runCommandWithTimeout(ctx context.Context, name string, args []string, mode commandOutputMode) (string, error) {
	cmd := exec.Command(name, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	var stdoutBuf, stderrBuf bytes.Buffer
	switch mode {
	case outputCombined:
		cmd.Stdout = &stdoutBuf
		cmd.Stderr = &stderrBuf
	default:
		cmd.Stderr = &stderrBuf
	}
	if err := cmd.Start(); err != nil {
		return "", err
	}
	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()

	select {
	case err := <-done:
		return commandOutput(stdoutBuf, stderrBuf, mode), err
	case <-ctx.Done():
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		err := <-done
		if err == nil {
			err = ctx.Err()
		}
		return commandOutput(stdoutBuf, stderrBuf, mode), err
	}
}

func commandOutput(stdoutBuf, stderrBuf bytes.Buffer, mode commandOutputMode) string {
	if mode == outputCombined {
		return stdoutBuf.String() + stderrBuf.String()
	}
	return stderrBuf.String()
}
