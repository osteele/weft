package agentdeploy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
)

type AgentCacheKeep struct{ Version, Reason string }
type AgentCacheEntry struct {
	Path, Version, Target, Reason string
	Bytes                         int64
}
type AgentCachePruneResult struct {
	Root                                         string
	Kept, Removed                                []AgentCacheEntry
	CurrentBytes, ReclaimableBytes, RemovedBytes int64
	Notes, Errors                                []string
}

// CollectAgentBuildCache collects only the lifetime-locked namespace. Older
// generations have readers outside this protocol and remain separate custody.
func CollectAgentBuildCache(root string, keep map[string][]AgentCacheKeep, apply bool) (AgentCachePruneResult, error) {
	result := AgentCachePruneResult{Root: root}
	if filepath.Base(root) != agentBuildCacheNamespace {
		return result, fmt.Errorf("collection requires the %s cache namespace", agentBuildCacheNamespace)
	}
	for _, name := range []string{"builds", "builds-v2"} {
		legacy := filepath.Join(filepath.Dir(root), name)
		if _, err := os.Lstat(legacy); err == nil {
			result.Notes = append(result.Notes, legacy+": retained; complete evidence that every incompatible reader, builder and descendant has finished is unavailable")
		} else if !os.IsNotExist(err) {
			result.Errors = append(result.Errors, fmt.Sprintf("inspect protected namespace %s: %v", legacy, err))
		}
	}
	rootInfo, err := os.Lstat(root)
	if os.IsNotExist(err) {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	if !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 {
		return result, fmt.Errorf("agent cache root is not a plain directory: %s", root)
	}
	versions, err := os.ReadDir(root)
	if err != nil {
		return result, err
	}
	for _, version := range versions {
		versionDir := filepath.Join(root, version.Name())
		if !version.IsDir() || !safeBundleVersion(version.Name()) {
			result.Notes = append(result.Notes, versionDir+": unrecognized entry retained")
			continue
		}
		targets, err := os.ReadDir(versionDir)
		if err != nil {
			result.Errors = append(result.Errors, fmt.Sprintf("read %s: %v", versionDir, err))
			continue
		}
		for _, target := range targets {
			targetDir := filepath.Join(versionDir, target.Name())
			if !target.IsDir() || !validTargetDir(target.Name()) {
				result.Notes = append(result.Notes, targetDir+": unrecognized entry retained")
				continue
			}
			path := filepath.Join(targetDir, bundleAgentName)
			info, err := os.Lstat(path)
			if os.IsNotExist(err) {
				continue
			}
			if err != nil {
				result.Errors = append(result.Errors, fmt.Sprintf("inspect %s: %v", path, err))
				continue
			}
			entry := AgentCacheEntry{Path: path, Version: version.Name(), Target: target.Name(), Bytes: info.Size()}
			result.CurrentBytes += entry.Bytes
			if !info.Mode().IsRegular() {
				entry.Reason = "not a regular cache binary"
			} else {
				for _, group := range [][]AgentCacheKeep{keep[entry.Target], keep["*"]} {
					for _, required := range group {
						if required.Version == entry.Version || required.Version == "*" {
							entry.Reason = required.Reason
							if entry.Reason == "" {
								entry.Reason = "required identity"
							}
							break
						}
					}
					if entry.Reason != "" {
						break
					}
				}
			}
			if entry.Reason != "" {
				result.Kept = append(result.Kept, entry)
				continue
			}
			handoff, err := tryCacheExclusive(path + ".use")
			if err != nil {
				entry.Reason = "live handoff or unknown cache ownership: " + err.Error()
				result.Kept = append(result.Kept, entry)
				continue
			}
			lock, err := tryCacheExclusive(path)
			if err != nil {
				if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
					entry.Reason = "live builder or reader owns cache lock"
				} else {
					entry.Reason = "unable to inspect cache ownership lock: " + err.Error()
				}
				result.Kept = append(result.Kept, entry)
				if err := unlockCache(handoff); err != nil {
					result.Errors = append(result.Errors, err.Error())
				}
				continue
			}
			current, statErr := os.Lstat(path)
			changed := statErr != nil || !os.SameFile(info, current) || current.Size() != info.Size() || !current.ModTime().Equal(info.ModTime())
			if changed {
				entry.Reason = "entry changed during collection; preserved"
				result.Kept = append(result.Kept, entry)
			} else {
				result.ReclaimableBytes += entry.Bytes
				if apply {
					if err := os.Remove(path); err != nil {
						entry.Reason = "removal failed"
						result.Kept = append(result.Kept, entry)
						result.Errors = append(result.Errors, fmt.Sprintf("remove %s: %v", path, err))
					} else {
						entry.Reason = "obsolete identity removed"
						result.Removed = append(result.Removed, entry)
						result.RemovedBytes += entry.Bytes
					}
				} else {
					entry.Reason = "obsolete identity would be removed"
					result.Removed = append(result.Removed, entry)
				}
			}
			if err := unlockCache(lock); err != nil {
				result.Errors = append(result.Errors, fmt.Sprintf("release ownership %s: %v", path, err))
			}
			if err := unlockCache(handoff); err != nil {
				result.Errors = append(result.Errors, fmt.Sprintf("release handoff ownership %s: %v", path, err))
			}
		}
	}
	sort.Slice(result.Kept, func(i, j int) bool { return result.Kept[i].Path < result.Kept[j].Path })
	sort.Slice(result.Removed, func(i, j int) bool { return result.Removed[i].Path < result.Removed[j].Path })
	return result, nil
}

func validTargetDir(target string) bool {
	goos, goarch, ok := strings.Cut(target, "-")
	return ok && validBundleTarget(goos) && validBundleTarget(goarch)
}

// A collector opens existing lock inodes without creating them, even in apply
// mode. Unknown ownership is a retention reason, not permission to invent proof.
func tryCacheExclusive(path string) (*os.File, error) {
	file, err := os.OpenFile(path+".lock", os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	lock := &buildCacheLock{file: file, path: path + ".lock"}
	if err := lock.verifyHeld(); err != nil {
		return nil, errors.Join(err, lock.Close())
	}
	return file, nil
}

func tryCacheShared(path string) (*os.File, error) {
	lock, err := acquireCacheLockContext(context.Background(), path, syscall.LOCK_SH)
	if err != nil {
		return nil, err
	}
	return lock.file, nil
}

func unlockCache(file *os.File) error {
	if file == nil {
		return nil
	}
	return errors.Join(syscall.Flock(int(file.Fd()), syscall.LOCK_UN), file.Close())
}

// BuiltAgent owns the cache path until Close, including the interval before
// its consumer opens the binary. Close is idempotent.
type BuiltAgent struct {
	Path string
	lock *buildCacheLock
}

func (agent *BuiltAgent) Close() error {
	if agent == nil {
		return nil
	}
	return agent.lock.Close()
}

func AcquireBuiltWithProgress(version, goos, goarch string, output io.Writer, progress BuildProgressFunc) (*BuiltAgent, error) {
	return acquireBuiltWithProgressContext(context.Background(), version, goos, goarch, output, progress)
}

func AgentBuildCacheRoot() string {
	cacheDir, err := os.UserCacheDir()
	if err != nil {
		cacheDir = filepath.Join(os.Getenv("HOME"), ".cache")
	}
	return filepath.Join(cacheDir, "weft", agentBuildCacheNamespace)
}

// RequiredAgentCacheKeep protects every version when the current source
// identity is absent or only names a revision rather than source bytes.
func RequiredAgentCacheKeep(version string) AgentCacheKeep {
	switch AgentVersionKindOf(version) {
	case AgentVersionSourceHash:
		return AgentCacheKeep{version, "current required identity"}
	case AgentVersionRevisionFallback:
		return AgentCacheKeep{"*", "current source hash unknown: revision fallback " + version}
	default:
		return AgentCacheKeep{"*", "current target identity unknown"}
	}
}

// InstalledAgentCacheKeeps validates Weft's executable-bound sidecar using the
// same schema and file-identity checks as normal installed-agent resolution.
func InstalledAgentCacheKeeps(executable string) (map[string][]AgentCacheKeep, error) {
	executable, err := filepath.EvalSymlinks(executable)
	if err != nil {
		return nil, err
	}
	record, err := readInstalledAgentIdentityRecord(installedAgentIdentityPathForExecutable(executable), executable)
	if err != nil {
		return nil, err
	}
	keeps := make(map[string][]AgentCacheKeep, len(record.PreparedTargets))
	for _, target := range record.PreparedTargets {
		keeps[target] = []AgentCacheKeep{{record.AgentVersion, "retained CLI executable identity"}}
	}
	return keeps, nil
}
