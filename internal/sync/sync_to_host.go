package sync

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	gosync "sync"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/dataloc"
)

// SyncSourcesToHost syncs source files and extra paths to a remote host.
// localDir is the absolute local path; remoteDir is the path on the remote host.
// Skips syncing when the target host is the local machine (same hostname)
// to avoid rsyncing a directory to itself, and returns nil.
//
// Every origin this function reads — project, sibling roots, overlays, extra
// paths — is read under an active read publication-use hold before its bytes
// leave the machine.
func SyncSourcesToHost(ctx context.Context, database *sql.DB, host, localDir, remoteDir string, inputs []string, jobID int64) error {
	return SyncSourcesToHostForCommands(ctx, database, host, localDir, remoteDir, inputs, nil, jobID)
}

func SyncSourcesToHostForCommands(ctx context.Context, database *sql.DB, host, localDir, remoteDir string, inputs []string, commands []string, jobID int64) error {
	return syncSourcesToHost(ctx, database, host, localDir, remoteDir, inputs, commands, jobID, func() error {
		return SyncSources(ctx, database, host, localDir, remoteDir, jobID)
	}, nil)
}

// beforeWrite observes every destination that a source sync may modify,
// including sibling roots and attempts that fail after partially writing.
func SyncSourcesToHostWithTimeout(ctx context.Context, database *sql.DB, host, localDir, remoteDir string, inputs []string, timeout time.Duration, beforeWrite func(string), jobID int64) error {
	return syncSourcesToHost(ctx, database, host, localDir, remoteDir, inputs, nil, jobID, func() error {
		return SyncSourcesWithTimeout(ctx, database, host, localDir, remoteDir, timeout, jobID)
	}, beforeWrite)
}

func syncSourcesToHost(ctx context.Context, database *sql.DB, host, localDir, remoteDir string, inputs []string, commands []string, jobID int64, syncProject func() error, beforeWrite func(string)) error {
	if localDir == "" {
		return nil
	}
	if IsLocalHost(host) {
		return nil
	}
	// Scope and root discovery reads original bytes — pyproject.toml, PEP 723
	// script metadata, the project config, ignore rules — so the base
	// whole-root read hold is acquired from metadata-only canonical identity
	// before the first read. The per-directory rsyncs reacquire their own
	// holds (SyncSources*), so the base hold is released once discovery is
	// complete; the external overlay and extra-path holds stay held until
	// their rsyncs finish, so a refused external scope stops the whole
	// dispatch before any source is published.
	var derived []dataloc.UVPathSource
	var siblingRoots []SourceRoot
	var externalOrigins []PublicationOrigin
	var extraPaths []string
	discoveryErr := UnderSourceDiscoveryHold(ctx, database, []int64{jobID}, localDir, func() error {
		var err error
		if derived, err = dataloc.ScanUVPathSources(localDir, commands); err != nil {
			return err
		}
		if externalOrigins, err = externalSyncScopeOrigins(localDir, inputs); err != nil {
			return err
		}
		if len(config.ProjectSiblingRoots(localDir)) > 0 || len(derived) > 0 {
			roots, _, resolveErr := ResolveSourceRootsForCommands(localDir, commands)
			if resolveErr != nil {
				return resolveErr
			}
			siblingRoots = roots[1:]
		}
		extraPaths = CollectExtraPaths(nonLocalInputs(inputs), localDir)
		return nil
	})
	if discoveryErr != nil {
		return discoveryErr
	}
	leases, err := BeginPublicationUses(ctx, database, PublicationUseKindRead, []int64{jobID}, externalOrigins)
	if err != nil {
		return err
	}
	releaseExternal := func(syncErr error) error {
		if releaseErr := ClosePublicationUses(leases); releaseErr != nil {
			return errors.Join(syncErr, fmt.Errorf("release publication use: %w", releaseErr))
		}
		return syncErr
	}
	if beforeWrite != nil {
		beforeWrite(remoteDir)
	}
	if err := syncProject(); err != nil {
		return releaseExternal(err)
	}
	for _, root := range siblingRoots {
		siblingRemoteDir := path.Join(path.Dir(strings.TrimRight(remoteDir, "/")), root.MountBasename)
		if beforeWrite != nil {
			beforeWrite(siblingRemoteDir)
		}
		if err := SyncSources(ctx, database, host, root.LocalPath, siblingRemoteDir, jobID); err != nil {
			return releaseExternal(err)
		}
	}
	overlays, err := LocalInputOverlays(localDir, inputs, SkipMissingLocalInput)
	if err != nil {
		return releaseExternal(err)
	}
	if len(overlays) > 0 {
		if err := SyncLocalInputOverlays(ctx, database, host, remoteDir, overlays, jobID); err != nil {
			return releaseExternal(err)
		}
	}
	if len(extraPaths) > 0 {
		if beforeWrite != nil {
			for _, remotePath := range extraPaths {
				beforeWrite(remotePath)
			}
		}
		if err := SyncExtraPaths(ctx, database, host, extraPaths, jobID); err != nil {
			return releaseExternal(err)
		}
	}
	return releaseExternal(nil)
}

// externalSyncScopeOrigins resolves the external read scopes (declared local:
// overlays and extra file paths) that a sync-to-host dispatch reads from
// outside the project's own rsync. Inspection failure is a typed refusal so
// dispatch never reads an uninspectable scope unowned.
func externalSyncScopeOrigins(localDir string, inputs []string) ([]PublicationOrigin, error) {
	overlays, err := LocalInputOverlays(localDir, inputs, SkipMissingLocalInput)
	if err != nil {
		return nil, err
	}
	var origins []PublicationOrigin
	for _, overlay := range overlays {
		origin, err := publicationOriginForOverlay(overlay)
		if err != nil {
			return nil, err
		}
		origins = append(origins, origin)
	}
	extraPaths := CollectExtraPaths(nonLocalInputs(inputs), localDir)
	for _, extra := range extraPaths {
		if strings.HasPrefix(extra, "~/") {
			home, err := os.UserHomeDir()
			if err != nil || home == "" {
				return nil, fmt.Errorf("%w: resolve home for extra path %q", ErrPublicationScopeUnknown, extra)
			}
			extra = filepath.Join(home, extra[2:])
		}
		origin, err := PublicationOriginForFile(extra)
		if err != nil {
			return nil, err
		}
		origins = append(origins, origin)
	}
	return origins, nil
}

var (
	cachedHostname     string
	cachedHostnameOnce gosync.Once
)

// IsLocalHost returns true if the given host is the local machine.
func IsLocalHost(host string) bool {
	if host == "" || host == "localhost" || host == "127.0.0.1" || host == "::1" {
		return true
	}
	cachedHostnameOnce.Do(func() {
		cachedHostname, _ = os.Hostname()
	})
	return cachedHostname != "" && host == cachedHostname
}

// ExpandTildeDir expands a tilde-prefixed directory to an absolute path
// using the current user's home directory. Returns "" if the path cannot
// be resolved.
func ExpandTildeDir(dir string) string {
	if dir == "" {
		return ""
	}
	if strings.HasPrefix(dir, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return ""
		}
		return filepath.Join(home, dir[2:])
	}
	if filepath.IsAbs(dir) {
		return dir
	}
	return ""
}
