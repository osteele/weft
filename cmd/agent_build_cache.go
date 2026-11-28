package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/osteele/weft/internal/agentdeploy"
	"github.com/osteele/weft/internal/sysload"
	"github.com/spf13/cobra"
)

func pruneAgentBuildCache(cmd *cobra.Command, apply bool) error {
	keeps := make(map[string][]agentdeploy.AgentCacheKeep)
	var failures []error
	for _, target := range []string{runtime.GOOS + "-" + runtime.GOARCH, "linux-amd64"} {
		if _, exists := keeps[target]; exists {
			continue
		}
		goos, goarch, _ := strings.Cut(target, "-")
		version, err := agentdeploy.LocalAgentVersionForTarget(goos, goarch)
		if err != nil {
			version = ""
			failures = append(failures, fmt.Errorf("current %s identity: %w", target, err))
		}
		keep := agentdeploy.RequiredAgentCacheKeep(version)
		keeps[target] = []agentdeploy.AgentCacheKeep{keep}
		if err == nil && keep.Version == "*" {
			failures = append(failures, fmt.Errorf("current %s identity: %s", target, keep.Reason))
		}
	}
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, sysload.ScaleBudget(30*time.Second))
	defer cancel()
	retained, censusErr := agentHostSyncRollbackIdentities(ctx)
	if censusErr != nil {
		keeps["*"] = []agentdeploy.AgentCacheKeep{{Version: "*", Reason: "retained CLI identities unknown: " + censusErr.Error()}}
		failures = append(failures, censusErr)
	} else {
		for target, entries := range retained {
			keeps[target] = append(keeps[target], entries...)
		}
	}
	result, err := agentdeploy.CollectAgentBuildCache(agentdeploy.AgentBuildCacheRoot(), keeps, apply)
	if err != nil {
		return errors.Join(append(failures, err)...)
	}
	mode := "preview"
	if apply {
		mode = "applied"
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Agent executable cache (%s): %s\n", mode, result.Root)
	fmt.Fprintf(cmd.OutOrStdout(), "Logical bytes: resident=%d eligible=%d removed=%d; physical reclamation may differ\n", result.CurrentBytes, result.ReclaimableBytes, result.RemovedBytes)
	for _, entry := range result.Kept {
		fmt.Fprintf(cmd.OutOrStdout(), "KEEP %s (%d bytes): %s\n", entry.Path, entry.Bytes, entry.Reason)
	}
	for _, entry := range result.Removed {
		action := "WOULD REMOVE"
		if apply {
			action = "REMOVED"
		}
		fmt.Fprintf(cmd.OutOrStdout(), "%s %s (%d bytes): %s\n", action, entry.Path, entry.Bytes, entry.Reason)
	}
	for _, note := range result.Notes {
		fmt.Fprintln(cmd.OutOrStdout(), note)
	}
	for _, detail := range result.Errors {
		fmt.Fprintln(cmd.ErrOrStderr(), detail)
		failures = append(failures, errors.New(detail))
	}
	return errors.Join(failures...)
}

type hostSyncReleaseGC struct {
	Schema   string `json:"schema"`
	Evidence struct {
		Processes struct {
			State string `json:"state"`
		} `json:"processes"`
		Files struct {
			State string `json:"state"`
		} `json:"files"`
	} `json:"evidence"`
	Stores []struct {
		Tool   string   `json:"tool"`
		Status string   `json:"status"`
		Errors []string `json:"errors"`
		Kept   []struct {
			Path string `json:"path"`
		} `json:"kept"`
	} `json:"stores"`
}

func agentHostSyncRollbackIdentities(ctx context.Context) (map[string][]agentdeploy.AgentCacheKeep, error) {
	output, err := exec.CommandContext(ctx, "agent-host-sync", "releases", "gc", "--tool", "weft", "--dry-run", "--json").Output()
	if err != nil {
		return nil, fmt.Errorf("retained CLI census unavailable: %w", err)
	}
	return parseRetainedAgentCacheIdentities(output)
}

func parseRetainedAgentCacheIdentities(output []byte) (map[string][]agentdeploy.AgentCacheKeep, error) {
	var report hostSyncReleaseGC
	if err := json.Unmarshal(output, &report); err != nil {
		return nil, fmt.Errorf("decode retained CLI census: %w", err)
	}
	if report.Schema != "agent-host-sync.releases-gc/v1" {
		return nil, fmt.Errorf("unsupported retained CLI census schema %q", report.Schema)
	}
	if report.Evidence.Processes.State != "complete" || report.Evidence.Files.State != "complete" {
		return nil, fmt.Errorf("incomplete retained CLI census (processes=%q files=%q)", report.Evidence.Processes.State, report.Evidence.Files.State)
	}
	result := make(map[string][]agentdeploy.AgentCacheKeep)
	stores := 0
	for _, store := range report.Stores {
		if store.Tool != "weft" {
			continue
		}
		stores++
		if store.Status != "collected" || len(store.Errors) != 0 || len(store.Kept) == 0 {
			return nil, fmt.Errorf("retained Weft release inventory is unknown (status=%q errors=%v)", store.Status, store.Errors)
		}
		for _, release := range store.Kept {
			if !filepath.IsAbs(release.Path) {
				return nil, errors.New("retained release has no absolute public path")
			}
			sidecars, err := filepath.Glob(filepath.Join(release.Path, "*.agent-version.json"))
			if err != nil {
				return nil, err
			}
			adjacent, err := filepath.Glob(release.Path + ".agent-version.json")
			if err != nil {
				return nil, err
			}
			sidecars = append(sidecars, adjacent...)
			if len(sidecars) == 0 {
				return nil, fmt.Errorf("retained release has no executable-bound Weft identity: %s", release.Path)
			}
			for _, sidecar := range sidecars {
				executable := strings.TrimSuffix(sidecar, ".agent-version.json")
				keeps, err := agentdeploy.InstalledAgentCacheKeeps(executable)
				if err != nil {
					return nil, fmt.Errorf("retained CLI identity %s: %w", executable, err)
				}
				for target, entries := range keeps {
					result[target] = append(result[target], entries...)
				}
			}
		}
	}
	if stores != 1 {
		return nil, fmt.Errorf("expected one Weft release store, observed %d", stores)
	}
	return result, nil
}
