// Package prestage transfers missing input data to a target host before
// dispatching a job, so jobs don't fail or run slowly due to missing data.
package prestage

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"time"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/ssh"
	"github.com/osteele/weft/internal/transferbw"
)

// OpPreStage is the oplog operation for pre-staging transfers.
const OpPreStage = "prestage.transfer"

// Transfer describes a single data transfer needed before dispatch.
type Transfer struct {
	Asset      dataloc.DataAsset
	SourceHost string
	SizeBytes  int64
	RemotePath string // path on the source host
}

// Plan describes all transfers needed to prepare a target host for a job.
type Plan struct {
	Host       string
	HFCacheDir string // target host's resolved HF hub cache dir; required when transfers are needed
	Transfers  []Transfer
}

// TotalBytes returns the total bytes to transfer.
func (p *Plan) TotalBytes() int64 {
	var total int64
	for _, t := range p.Transfers {
		total += t.SizeBytes
	}
	return total
}

// BuildPlan determines which inputs are missing on the target host and
// identifies source hosts that have them. Returns a plan with zero
// transfers if all data is already local.
// hfCacheDir is the resolved HF hub cache directory on the target host
// (e.g. from HostSpec.HFCacheDir). If empty and any HF transfer is needed,
// an error is returned with guidance to run 'weft host discover'.
func BuildPlan(db *sql.DB, targetHost string, hfCacheDir string, inputs []string) (*Plan, error) {
	plan := &Plan{Host: targetHost, HFCacheDir: hfCacheDir}

	for _, ref := range inputs {
		asset, ok := dataloc.ParseAssetRef(ref)
		if !ok {
			continue
		}
		if asset.Kind == dataloc.AssetHFFile {
			// Donor rsync granularity is a whole repo-cache directory, which
			// can neither prove the pinned revision/file is present nor avoid
			// copying far more than the declared input. Exact-file inputs are
			// staged by the direct hf_hub_download rung (DownloadAssetToHost,
			// hf-file kind), which fetches only the pinned filename at the
			// pinned revision and verifies it before recording readiness.
			continue
		}

		entries, err := dataloc.FindAssetHosts(context.Background(), db, asset)
		if err != nil {
			slog.Warn("failed to find asset hosts", "component", "prestage", "asset", asset, "error", err)
			continue
		}

		// Check if target already has it
		isLocal := false
		for _, e := range entries {
			if e.Host == targetHost {
				isLocal = true
				break
			}
		}
		if isLocal {
			continue
		}

		// Find best source (prefer largest known copy for integrity)
		var bestSource *dataloc.HostDataEntry
		for i := range entries {
			e := &entries[i]
			if e.Host == "" || e.Host == targetHost {
				continue
			}
			if e.Path == "" {
				continue
			}
			if bestSource == nil || e.SizeBytes > bestSource.SizeBytes {
				bestSource = e
			}
		}

		if bestSource == nil {
			// No source with a known path — skip
			continue
		}

		if hfCacheDir == "" {
			return nil, fmt.Errorf(
				"cannot prestage %s to %s: hf_cache_dir not configured for target host; run 'weft host discover %s'",
				asset, targetHost, targetHost,
			)
		}

		plan.Transfers = append(plan.Transfers, Transfer{
			Asset:      asset,
			SourceHost: bestSource.Host,
			SizeBytes:  bestSource.SizeBytes,
			RemotePath: bestSource.Path,
		})
	}

	return plan, nil
}

// Execute runs all transfers in the plan via rsync over SSH.
// Each transfer rsyncs from sourceHost to targetHost.
// If db is non-nil, successful transfers are recorded as bandwidth observations.
// Returns nil if all transfers succeed; returns the first error encountered
// but attempts all transfers (best-effort).
func Execute(db *sql.DB, plan *Plan, timeout time.Duration) error {
	if len(plan.Transfers) == 0 {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var firstErr error
	for _, t := range plan.Transfers {
		start := time.Now()
		err := runTransfer(ctx, t, plan.Host, plan.HFCacheDir)
		elapsed := time.Since(start)

		if err != nil {
			oplog.Log(OpPreStage,
				oplog.WithHost(plan.Host),
				oplog.WithDetailf("FAILED %s from %s (%d bytes)", t.Asset, t.SourceHost, t.SizeBytes),
				oplog.WithError(err),
				oplog.WithDuration(elapsed),
			)
			if firstErr == nil {
				firstErr = fmt.Errorf("transfer %s from %s to %s: %w", t.Asset, t.SourceHost, plan.Host, err)
			}
			continue
		}

		oplog.Log(OpPreStage,
			oplog.WithHost(plan.Host),
			oplog.WithDetailf("%s from %s (%d bytes)", t.Asset, t.SourceHost, t.SizeBytes),
			oplog.WithDuration(elapsed),
		)

		if db != nil {
			src := transferbw.OnPremEndpoint(t.SourceHost)
			dst := transferbw.OnPremEndpoint(plan.Host)
			if err := transferbw.RecordObservation(db, src, dst, t.SizeBytes, elapsed); err != nil {
				slog.Warn("failed to record transfer bandwidth observation", "component", "prestage", "error", err)
			}
		}
	}

	return firstErr
}

// runTransfer executes a single rsync from sourceHost:remotePath to targetHost.
// hfCacheDir is the target host's resolved HF hub cache directory.
// It first tries a push (SSH into source, rsync to target). If that fails with a
// connection error, it falls back to a pull (SSH into target, rsync from source),
// which works when the target can reach the source but not vice versa.
func runTransfer(ctx context.Context, t Transfer, targetHost string, hfCacheDir string) error {
	const peerConnectTimeout = 15 * time.Second
	rsyncSSH := shellQuote(ssh.BatchModeRsyncCommand(peerConnectTimeout, "ConnectionAttempts=1"))
	destPath := filepath.Join(hfCacheDir, filepath.Base(t.RemotePath))
	srcPath := rsyncDirectoryContents(t.RemotePath)
	dstPath := rsyncDirectoryContents(destPath)

	pushCmd := fmt.Sprintf("rsync -az --timeout=300 -e %s %s %s", rsyncSSH,
		shellQuote(srcPath), rsyncRemoteArg(targetHost, dstPath))
	_, stderr, err := ssh.RunWithContext(ctx, t.SourceHost, pushCmd)
	if err == nil {
		return nil
	}
	pushErr := fmt.Errorf("rsync: %s: %w", stderr, err)

	// Push failed — if it looks like a connectivity failure from source to target,
	// try pulling from target instead (target SSHes into source).
	if !ssh.IsConnectionError(stderr) {
		return pushErr
	}

	pullCmd := fmt.Sprintf("mkdir -p %s && rsync -az --timeout=300 -e %s %s %s",
		shellQuote(destPath), rsyncSSH, rsyncRemoteArg(t.SourceHost, srcPath), shellQuote(dstPath))
	_, stderr2, err2 := ssh.RunWithContext(ctx, targetHost, pullCmd)
	if err2 != nil {
		// Report both errors so it's clear what was tried
		return fmt.Errorf("push (%w); pull: rsync: %s: %v", pushErr, stderr2, err2)
	}
	return nil
}

func rsyncDirectoryContents(path string) string {
	return strings.TrimRight(path, "/") + "/"
}

func rsyncRemoteArg(host, path string) string {
	return ssh.RsyncTarget(host) + ":" + shellQuote(path)
}

func shellQuote(s string) string {
	return "'" + ssh.EscapeForSingleQuotes(s) + "'"
}
