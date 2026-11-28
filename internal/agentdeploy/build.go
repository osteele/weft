package agentdeploy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// ErrAgentNotAvailable is returned when the agent binary for a platform is not
// available in the binaries/ directory. Callers should warn and continue rather
// than treating this as a fatal error.
var ErrAgentNotAvailable = errors.New("agent binary not available for this platform")

var errAgentIdentityMismatch = errors.New("installed agent identity does not match build source")

// ExtractFunc is the function signature for extracting an agent binary.
// outputPath is a private staging path owned by the caller, never the cache
// path; the caller verifies and publishes what it leaves there.
// Tests can replace it with SetExtractFunc to avoid requiring a bundled tree.
type ExtractFunc func(version, goos, goarch, outputPath string) error

var (
	extractFunc       ExtractFunc = defaultExtractFunc
	buildRepoRootFunc             = RepoRoot
)

// SetExtractFunc replaces the extract execution function.
// Returns a cleanup function that restores the original.
func SetExtractFunc(fn ExtractFunc) func() {
	original := extractFunc
	extractFunc = fn
	return func() { extractFunc = original }
}

// agentBuildCacheNamespace isolates lifetime-locked readers from clients that
// release build ownership before copying or uploading cached bytes. Older
// clients cannot read or publish here. The older namespaces remain protected
// until their readers, builders and descendants are positively drained.
const agentBuildCacheNamespace = "builds-v3"

// Bounds for waiting on another owner of the same cache entry. Remote builds
// legitimately take minutes; the wait ends in an error, never in takeover.
var (
	buildLockWait = 10 * time.Minute
	buildLockPoll = 200 * time.Millisecond
)

// CachePath returns the local cache path for a built agent binary. Every
// publisher, builder, importer and reader of prepared agents uses this path.
// Layout: <user cache>/weft/builds-v3/<version>/<goos>-<goarch>/weft-agent
func CachePath(version, goos, goarch string) string {
	cacheDir, err := os.UserCacheDir()
	if err != nil {
		cacheDir = filepath.Join(os.Getenv("HOME"), ".cache")
	}
	key := goos + "-" + goarch
	return filepath.Join(cacheDir, "weft", agentBuildCacheNamespace, version, key, bundleAgentName)
}

// EnsureBuilt checks the local build cache and extracts the agent binary from
// the binaries/ directory if the cached binary is missing. Returns the path to
// the binary, or ErrAgentNotAvailable if no binary exists for this platform.
// On-demand build progress is discarded; use EnsureBuiltWithOutput to stream it.
func EnsureBuilt(version, goos, goarch string) (string, error) {
	return EnsureBuiltWithProgress(version, goos, goarch, io.Discard, nil)
}

// EnsureBuiltWithOutput is like EnsureBuilt but streams on-demand build progress
// (Fly builder start, source rsync, compile, download, stop) to output.
func EnsureBuiltWithOutput(version, goos, goarch string, output io.Writer) (string, error) {
	return EnsureBuiltWithProgress(version, goos, goarch, output, nil)
}

// EnsureBuiltWithProgress is like EnsureBuiltWithOutput but also reports
// coarse phase changes via onProgress. Callers that render their own UI
// (e.g. TUIs) typically pass io.Discard for output and use onProgress.
func EnsureBuiltWithProgress(version, goos, goarch string, output io.Writer, onProgress BuildProgressFunc) (string, error) {
	return EnsureBuiltWithProgressContext(context.Background(), version, goos, goarch, output, onProgress)
}

// EnsureBuiltWithProgressContext is like EnsureBuiltWithProgress but also stops
// waiting for a cache owner or builder subprocess when ctx is canceled.
func EnsureBuiltWithProgressContext(ctx context.Context, version, goos, goarch string, output io.Writer, onProgress BuildProgressFunc) (string, error) {
	agent, err := acquireBuiltWithProgressContext(ctx, version, goos, goarch, output, onProgress)
	if err != nil {
		return "", err
	}
	return agent.Path, agent.Close()
}

func acquireBuiltWithProgressContext(ctx context.Context, version, goos, goarch string, output io.Writer, onProgress BuildProgressFunc) (*BuiltAgent, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if output == nil {
		output = io.Discard
	}
	if onProgress == nil {
		onProgress = func(string) {}
	}
	path := CachePath(version, goos, goarch)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create cache dir: %w", err)
	}
	// flock conversion need not be atomic on every platform. A separate
	// shared handoff lock excludes collection until the read lease exists.
	handoff, err := acquireCacheLockContext(ctx, path+".use", syscall.LOCK_SH)
	if err != nil {
		return nil, err
	}
	defer handoff.Close()
	onProgress("checking local agent cache")
	if _, err := os.Stat(path); err == nil {
		lock, err := acquireCacheLockContext(ctx, path, syscall.LOCK_SH)
		if err != nil {
			return nil, err
		}
		if _, err := os.Stat(path); err == nil {
			onProgress("using local agent cache")
			return &BuiltAgent{Path: path, lock: lock}, nil
		} else if !os.IsNotExist(err) {
			return nil, errors.Join(err, lock.Close())
		}
		if err := lock.Close(); err != nil {
			return nil, err
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	onProgress("waiting for agent build lock")
	lock, err := acquireBuildLockContext(ctx, path)
	if err != nil {
		return nil, fmt.Errorf("acquire build lock: %w", err)
	}
	transferred := false
	defer func() {
		if !transferred {
			_ = lock.Close()
		}
	}()
	lease := func() (*BuiltAgent, error) {
		if err := lock.verifyHeld(); err != nil {
			return nil, err
		}
		// The handoff lock excludes collection during this conversion.
		if err := syscall.Flock(int(lock.file.Fd()), syscall.LOCK_SH); err != nil {
			return nil, err
		}
		transferred = true
		return &BuiltAgent{Path: path, lock: lock}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := os.Stat(path); err == nil {
		onProgress("using local agent cache")
		return lease()
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	stagingDir, err := os.MkdirTemp(filepath.Dir(path), ".weft-agent-stage-*")
	if err != nil {
		return nil, fmt.Errorf("create agent staging directory: %w", err)
	}
	defer os.RemoveAll(stagingDir)
	staged := filepath.Join(stagingDir, bundleAgentName)
	onProgress("extracting bundled agent")
	err = extractFunc(version, goos, goarch, staged)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if err == nil {
		if verifyErr := verifyStagedAgent(staged, goos, goarch); verifyErr != nil {
			err = fmt.Errorf("%w for %s/%s: bundled agent failed verification: %w", ErrAgentNotAvailable, goos, goarch, verifyErr)
		}
	}
	if err != nil {
		if removeErr := os.Remove(staged); removeErr != nil && !os.IsNotExist(removeErr) {
			return nil, fmt.Errorf("discard rejected staged agent: %w", removeErr)
		}
		if guardErr := ensureCurrentBuildVersionMatchesInstalledIdentity(version, goos, goarch); guardErr != nil {
			return nil, fmt.Errorf("no cached agent binary for %s/%s: %w", goos, goarch, guardErr)
		}
		if buildErr := buildOnDemand(ctx, version, goos, goarch, staged, output, onProgress); buildErr != nil {
			if errors.Is(err, ErrAgentNotAvailable) {
				return nil, buildErr
			}
			return nil, fmt.Errorf("extract bundled agent binary: %w; on-demand build failed: %v", err, buildErr)
		}
		if verifyErr := verifyStagedAgent(staged, goos, goarch); verifyErr != nil {
			return nil, fmt.Errorf("verify on-demand agent build for %s/%s: %w", goos, goarch, verifyErr)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := publishVerifiedAgent(lock, staged, path, goos, goarch); err != nil {
		return nil, err
	}
	return lease()
}

// verifyStagedAgent accepts only a complete regular executable whose Go build
// metadata names the agent main package and the requested target.
func verifyStagedAgent(path, goos, goarch string) error {
	_, err := inspectGoBinary(path, agentMainPackage, goos, goarch)
	return err
}

// publishVerifiedAgent renames privately staged agent bytes onto cachePath
// while lock is held. The bytes are re-inspected and flushed first, and the
// rename is refused if the lock no longer guards cachePath. Any failure leaves
// cachePath exactly as it was; the caller removes its own staging.
func publishVerifiedAgent(lock *buildCacheLock, staged, cachePath, goos, goarch string) error {
	if err := verifyStagedAgent(staged, goos, goarch); err != nil {
		return fmt.Errorf("verify staged agent: %w", err)
	}
	if err := syncRegularFile(staged); err != nil {
		return fmt.Errorf("flush staged agent: %w", err)
	}
	if err := lock.verifyHeld(); err != nil {
		return err
	}
	if err := os.Rename(staged, cachePath); err != nil {
		return fmt.Errorf("publish agent cache: %w", err)
	}
	return nil
}

func syncRegularFile(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	syncErr := file.Sync()
	if closeErr := file.Close(); syncErr == nil {
		syncErr = closeErr
	}
	return syncErr
}

func ensureCurrentBuildVersionMatchesInstalledIdentity(version, goos, goarch string) error {
	return ensureBuildVersionMatchesInstalledIdentity(
		version,
		goos,
		goarch,
		func() (string, error) {
			return installedAgentIdentityForCurrentExecutableTarget(goos, goarch)
		},
		LocalAgentSourceVersion,
	)
}

func ensureBuildVersionMatchesInstalledIdentity(
	version, goos, goarch string,
	installedIdentity func() (string, error),
	sourceIdentity func() (string, error),
) error {
	installedVersion, identityErr := installedIdentity()
	if identityErr != nil || installedVersion != version {
		return nil
	}
	sourceVersion, sourceErr := sourceIdentity()
	if sourceErr == nil && sourceVersion == version {
		return nil
	}
	reason := "the source checkout is unavailable"
	if sourceErr == nil {
		reason = fmt.Sprintf("the source checkout has agent version %s", sourceVersion)
	}
	return fmt.Errorf(
		"%w: installed agent identity %s cannot label a %s/%s build because %s; rerun just install or rebuild with --from-source --record-installed-identity",
		errAgentIdentityMismatch,
		version,
		goos,
		goarch,
		reason,
	)
}

var errBuildLockReplaced = errors.New("agent build lock file no longer names the held inode")

// buildCacheLock is exclusive ownership of one agent cache entry: a kernel
// flock on a persistent sibling "<entry>.lock" file. The kernel releases it
// when the owner closes it or exits for any reason, so waiters never infer
// that an owner is gone from PIDs, ages or unreadable contents. The file is
// never unlinked, keeping every process on the same inode. Its descriptor is
// close-on-exec, so builder subprocesses cannot inherit or extend ownership.
type buildCacheLock struct {
	file *os.File
	path string
}

// acquireBuildLock waits up to buildLockWait for exclusive ownership of the
// cache entry at outputPath. Timing out is an error, never a takeover.
func acquireBuildLock(outputPath string) (*buildCacheLock, error) {
	return acquireBuildLockContext(context.Background(), outputPath)
}

func acquireBuildLockContext(ctx context.Context, outputPath string) (*buildCacheLock, error) {
	return acquireCacheLockContext(ctx, outputPath, syscall.LOCK_EX)
}

func acquireCacheLockContext(ctx context.Context, outputPath string, operation int) (*buildCacheLock, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	lockPath := outputPath + ".lock"
	deadline := time.Now().Add(buildLockWait)
	var file *os.File
	defer func() {
		if file != nil {
			_ = file.Close()
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if file == nil {
			opened, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
			if err != nil {
				return nil, fmt.Errorf("open agent build lock %s: %w", lockPath, err)
			}
			file = opened
		}
		err := syscall.Flock(int(file.Fd()), operation|syscall.LOCK_NB)
		if err == nil {
			lock := &buildCacheLock{file: file, path: lockPath}
			heldErr := lock.verifyHeld()
			if heldErr == nil {
				file = nil
				return lock, nil
			}
			if !errors.Is(heldErr, errBuildLockReplaced) {
				return nil, heldErr
			}
			// Something outside this protocol unlinked or replaced the file
			// while we waited. Ownership of an orphaned inode excludes nobody;
			// contend for whatever inode the path names now.
			_ = file.Close()
			file = nil
		} else if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EINTR) {
			return nil, fmt.Errorf("lock agent build cache %s: %w", lockPath, err)
		}
		if !time.Now().Before(deadline) {
			return nil, fmt.Errorf("timeout after %s waiting for agent build lock %s", buildLockWait, lockPath)
		}
		timer := time.NewTimer(buildLockPoll)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

// verifyHeld reports whether the lock path still names the locked inode. A
// lookup failure other than absence is an error, not evidence of replacement.
func (l *buildCacheLock) verifyHeld() error {
	if l == nil || l.file == nil {
		return errors.New("agent build lock is not held")
	}
	held, err := l.file.Stat()
	if err != nil {
		return fmt.Errorf("inspect held agent build lock %s: %w", l.path, err)
	}
	current, err := os.Stat(l.path)
	if os.IsNotExist(err) {
		return fmt.Errorf("%w: %s", errBuildLockReplaced, l.path)
	}
	if err != nil {
		return fmt.Errorf("inspect agent build lock %s: %w", l.path, err)
	}
	if !os.SameFile(held, current) {
		return fmt.Errorf("%w: %s", errBuildLockReplaced, l.path)
	}
	return nil
}

// Close releases ownership and keeps the lock file, so a waiter that already
// holds a descriptor and every later arrival contend on the same inode.
func (l *buildCacheLock) Close() error {
	if l == nil || l.file == nil {
		return nil
	}
	err := syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
	if closeErr := l.file.Close(); err == nil {
		err = closeErr
	}
	l.file = nil
	return err
}

// BinariesVersion returns the version recorded in the binaries/ directory.
// Returns os.ErrNotExist if no VERSION file is present.
func BinariesVersion() (string, error) {
	root, err := buildRepoRootFunc()
	if err != nil {
		return "", err
	}
	versionFile := filepath.Join(root, "internal", "agentdeploy", "binaries", "VERSION")
	data, err := os.ReadFile(versionFile)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

// CheckAgentBinariesCurrent verifies that the local agent binary for
// linux/amd64 is available and matches the current version.
func CheckAgentBinariesCurrent() error {
	version, err := LocalAgentVersionForTarget("linux", "amd64")
	if err != nil {
		return fmt.Errorf("determine agent version: %w", err)
	}

	// Already in the build cache — good to go.
	if _, err := os.Stat(CachePath(version, "linux", "amd64")); err == nil {
		return nil
	}

	// Check embedded binaries directory.
	builtVersion, err := BinariesVersion()
	if err == nil && builtVersion == version {
		return nil
	}
	return fmt.Errorf("%w for linux/amd64", ErrAgentNotAvailable)
}

func defaultExtractFunc(version, goos, goarch, outputPath string) error {
	root, err := buildRepoRootFunc()
	if err != nil {
		return fmt.Errorf("%w: source tree unavailable: %w", ErrAgentNotAvailable, err)
	}

	binDir := filepath.Join(root, "internal", "agentdeploy", "binaries")
	binName := fmt.Sprintf("weft-agent-%s-%s", goos, goarch)
	srcPath := filepath.Join(binDir, binName)

	// Check VERSION matches before opening the binary
	versionFile := filepath.Join(binDir, "VERSION")
	if versionData, err := os.ReadFile(versionFile); err == nil {
		if builtVersion := strings.TrimSpace(string(versionData)); builtVersion != version {
			return fmt.Errorf("%w for %s/%s: binary in binaries/ is version %s, need %s",
				ErrAgentNotAvailable, goos, goarch, builtVersion, version)
		}
	}

	src, err := os.Open(srcPath)
	if err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("%w for %s/%s: binary not found in internal/agentdeploy/binaries", ErrAgentNotAvailable, goos, goarch)
		}
		return fmt.Errorf("%w for %s/%s: %w", ErrAgentNotAvailable, goos, goarch, err)
	}
	defer src.Close()

	// outputPath is the caller's private staging path; readers never see it,
	// and the caller publishes it only after verification.
	dst, err := os.OpenFile(outputPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o755)
	if err != nil {
		return fmt.Errorf("create agent binary: %w", err)
	}

	if _, err := io.Copy(dst, src); err != nil {
		dst.Close()
		os.Remove(outputPath)
		return fmt.Errorf("write agent binary: %w", err)
	}
	if err := dst.Close(); err != nil {
		os.Remove(outputPath)
		return fmt.Errorf("close agent binary: %w", err)
	}
	return nil
}
