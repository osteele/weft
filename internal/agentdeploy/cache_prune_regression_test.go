package agentdeploy

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func putCacheFixture(t *testing.T, root, version, target string) string {
	t.Helper()
	path := filepath.Join(root, version, target, bundleAgentName)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("fixture"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{".lock", ".use.lock"} {
		if err := os.WriteFile(path+suffix, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return path
}

func TestCollectorKeepsCurrentRollbackAndRemovesObsolete(t *testing.T) {
	root := filepath.Join(t.TempDir(), agentBuildCacheNamespace)
	current := putCacheFixture(t, root, "current", "linux-amd64")
	rollback := putCacheFixture(t, root, "rollback", "linux-amd64")
	obsolete := putCacheFixture(t, root, "obsolete", "linux-amd64")
	keep := map[string][]AgentCacheKeep{
		"linux-amd64": {RequiredAgentCacheKeep("current"), {"rollback", "rollback required identity"}},
	}
	preview, err := CollectAgentBuildCache(root, keep, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(obsolete); err != nil {
		t.Fatalf("preview removed file: %v", err)
	}
	if preview.ReclaimableBytes != int64(len("fixture")) {
		t.Fatalf("reclaimable=%d", preview.ReclaimableBytes)
	}
	result, err := CollectAgentBuildCache(root, keep, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{current, rollback} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("required file removed: %s: %v", path, err)
		}
	}
	if _, err := os.Stat(obsolete); !os.IsNotExist(err) {
		t.Fatalf("obsolete retained: %v", err)
	}
	if result.RemovedBytes != int64(len("fixture")) {
		t.Fatalf("removed bytes=%d", result.RemovedBytes)
	}
}

func TestCollectorPreservesAllVersionsForUnavailableCurrentSourceIdentity(t *testing.T) {
	for _, tc := range []struct{ name, version string }{
		{"missing", ""},
		{"revision_fallback", "vcs-deadbeef1234"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), agentBuildCacheNamespace)
			paths := []string{
				putCacheFixture(t, root, "0123456789ab", "linux-amd64"),
				putCacheFixture(t, root, "fedcba987654", "linux-amd64"),
			}
			keep := map[string][]AgentCacheKeep{
				"linux-amd64": {RequiredAgentCacheKeep(tc.version)},
			}
			result, err := CollectAgentBuildCache(root, keep, true)
			if err != nil {
				t.Fatal(err)
			}
			if len(result.Removed) != 0 {
				t.Fatalf("unavailable current source identity authorized deletion: %+v", result.Removed)
			}
			for _, path := range paths {
				if body, err := os.ReadFile(path); err != nil || string(body) != "fixture" {
					t.Fatalf("source-identity uncertainty lost cached bytes: %q %v", body, err)
				}
			}
		})
	}
}

func TestCollectorPreservesActiveReaderAndPersistentLock(t *testing.T) {
	root := filepath.Join(t.TempDir(), agentBuildCacheNamespace)
	path := putCacheFixture(t, root, "old", "linux-amd64")
	reader, err := tryCacheShared(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	before, err := os.Stat(path + ".lock")
	if err != nil {
		t.Fatal(err)
	}
	result, err := CollectAgentBuildCache(root, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("active reader binary removed: %v", err)
	}
	if len(result.Kept) != 1 || !strings.Contains(result.Kept[0].Reason, "live builder or reader") {
		t.Fatalf("reason=%+v", result.Kept)
	}
	if err := unlockCache(reader); err != nil {
		t.Fatal(err)
	}
	if _, err := CollectAgentBuildCache(root, nil, true); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(path + ".lock")
	if err != nil || !os.SameFile(before, after) {
		t.Fatalf("persistent lock inode changed: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("obsolete entry remains: %v", err)
	}
}

func TestAcquireBuiltGuardsPreparationHandoffAndReturnedPath(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CACHE_HOME", filepath.Join(home, "cache"))
	root := AgentBuildCacheRoot()
	path := putCacheFixture(t, root, "leased", "linux-amd64")
	checkedHandoff := false
	agent, err := AcquireBuiltWithProgress("leased", "linux", "amd64", io.Discard, func(phase string) {
		if phase != "checking local agent cache" {
			return
		}
		checkedHandoff = true
		result, err := CollectAgentBuildCache(root, nil, true)
		if err != nil {
			t.Fatal(err)
		}
		if len(result.Removed) != 0 || len(result.Kept) != 1 || !strings.Contains(result.Kept[0].Reason, "handoff") {
			t.Fatalf("collection entered preparation/read handoff: %+v", result)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer agent.Close()
	if !checkedHandoff {
		t.Fatal("production preparation handoff was not exercised")
	}
	if _, err := CollectAgentBuildCache(root, nil, true); err != nil {
		t.Fatal(err)
	}
	if body, err := os.ReadFile(agent.Path); err != nil || string(body) != "fixture" {
		t.Fatalf("leased bytes unavailable: %q %v", body, err)
	}
	if err := agent.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := CollectAgentBuildCache(root, nil, true); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("released obsolete entry retained: %v", err)
	}
}

func TestCollectorDoesNotUnlinkBuilderLock(t *testing.T) {
	root := filepath.Join(t.TempDir(), agentBuildCacheNamespace)
	path := putCacheFixture(t, root, "old", "linux-amd64")
	builder, err := tryCacheExclusive(path)
	if err != nil {
		t.Fatal(err)
	}
	defer unlockCache(builder)
	before, err := os.Stat(path + ".lock")
	if err != nil {
		t.Fatal(err)
	}
	result, err := CollectAgentBuildCache(root, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Kept) != 1 {
		t.Fatalf("active builder not retained: %+v", result)
	}
	after, err := os.Stat(path + ".lock")
	if err != nil || !os.SameFile(before, after) {
		t.Fatalf("lock inode changed: %v", err)
	}
}

func TestCollectorPreservesEntryWhenOwnershipEvidenceMissing(t *testing.T) {
	root := filepath.Join(t.TempDir(), agentBuildCacheNamespace)
	path := putCacheFixture(t, root, "old", "linux-amd64")
	for _, suffix := range []string{".lock", ".use.lock"} {
		if err := os.Remove(path + suffix); err != nil {
			t.Fatal(err)
		}
	}
	result, err := CollectAgentBuildCache(root, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Kept) != 1 || !strings.Contains(result.Kept[0].Reason, "unknown cache ownership") {
		t.Fatalf("unknown ownership did not fail closed: %+v", result.Kept)
	}
	for _, suffix := range []string{".lock", ".use.lock"} {
		if _, err := os.Stat(path + suffix); !os.IsNotExist(err) {
			t.Fatalf("preview created ownership evidence: %v", err)
		}
	}
	if body, err := os.ReadFile(path); err != nil || string(body) != "fixture" {
		t.Fatalf("unknown bytes changed: %q %v", body, err)
	}
}

func TestCollectorProtectsIncompatibleGenerations(t *testing.T) {
	base := t.TempDir()
	for _, namespace := range []string{"builds", "builds-v2"} {
		old := putCacheFixture(t, filepath.Join(base, namespace), "old", "linux-amd64")
		if _, err := CollectAgentBuildCache(filepath.Join(base, namespace), nil, true); err == nil {
			t.Fatalf("collection accepted incompatible namespace %s", namespace)
		}
		if body, err := os.ReadFile(old); err != nil || string(body) != "fixture" {
			t.Fatalf("legacy bytes changed: %q %v", body, err)
		}
	}
	result, err := CollectAgentBuildCache(filepath.Join(base, agentBuildCacheNamespace), nil, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Notes) != 2 {
		t.Fatalf("protected namespaces not explained: %+v", result.Notes)
	}
}
