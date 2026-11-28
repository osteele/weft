package releases

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/agentdeploy"
)

func releaseFixture(t *testing.T) (Store, func(string) string) {
	t.Helper()
	root := t.TempDir()
	var err error
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	store := Store{Root: filepath.Join(root, "releases"), Aliases: []string{filepath.Join(root, "bin", "weft")}, Current: filepath.Join(root, "current")}
	return store, func(body string) string {
		path := filepath.Join(root, body)
		if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := agentdeploy.RecordPreparedIdentityForExecutable(path, agentdeploy.PreparedAgentIdentity{Version: "agent-v1", Targets: []string{"darwin-arm64"}}); err != nil {
			t.Fatal(err)
		}
		return path
	}
}

func mustInstall(t *testing.T, store Store, source string) string {
	t.Helper()
	id, err := store.Install(t.Context(), source)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestReleaseInstallRetainsImmediatePredecessor(t *testing.T) {
	store, source := releaseFixture(t)
	a := mustInstall(t, store, source("a"))
	b := mustInstall(t, store, source("b"))
	cSource := source("c")
	c := mustInstall(t, store, cSource)
	if again := mustInstall(t, store, cSource); again != c {
		t.Fatal("reinstall changed identity")
	}
	state, err := store.readState()
	if err != nil {
		t.Fatal(err)
	}
	if state.Active != c || state.Rollback != b {
		t.Fatalf("wrong activation history: %+v", state)
	}
	for _, id := range []string{a, b, c} {
		if _, err := os.Stat(filepath.Join(store.Root, id, "weft")); err != nil {
			t.Fatalf("release %s lost after install: %v", id, err)
		}
	}
	current, err := os.Readlink(store.Current)
	if err != nil {
		t.Fatal(err)
	}
	if current != filepath.Join(store.Root, c) {
		t.Fatalf("current is not release directory: %s", current)
	}
}

func TestUnpreparedExecutablePreservesActivationAndRollback(t *testing.T) {
	store, source := releaseFixture(t)
	a := mustInstall(t, store, source("a"))
	b := mustInstall(t, store, source("b"))
	unprepared := source("c")
	if err := os.WriteFile(unprepared, []byte("changed without agent preparation"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Install(t.Context(), unprepared); err == nil {
		t.Fatal("unprepared executable was activated")
	}
	state, err := store.readState()
	if err != nil {
		t.Fatal(err)
	}
	if state.Active != b || state.Rollback != a {
		t.Fatalf("failure advanced activation: %+v", state)
	}
	if err := store.checkAliases(b); err != nil {
		t.Fatal("failure changed usable aliases", err)
	}
}

func TestAgentOnlyUpgradeHasIndependentRollback(t *testing.T) {
	store, source := releaseFixture(t)
	binary := source("same-cli")
	a := mustInstall(t, store, binary)
	oldSidecar, err := os.ReadFile(filepath.Join(store.Root, a, "weft.agent-version.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, alias := range store.Aliases {
		if err := os.WriteFile(alias+".agent-version.json", oldSidecar, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := agentdeploy.RecordPreparedIdentityForExecutable(binary, agentdeploy.PreparedAgentIdentity{Version: "agent-v2", Targets: []string{"darwin-arm64"}}); err != nil {
		t.Fatal(err)
	}
	b := mustInstall(t, store, binary)
	if a == b {
		t.Fatal("agent-only upgrade collapsed into the existing release")
	}
	state, err := store.readState()
	if err != nil {
		t.Fatal(err)
	}
	if state.Active != b || state.Rollback != a {
		t.Fatalf("agent-only rollback was lost: %+v", state)
	}
	old, err := agentdeploy.PreparedIdentityForExecutable(filepath.Join(store.Root, a, "weft"))
	if err != nil {
		t.Fatal(err)
	}
	current, err := agentdeploy.PreparedIdentityForExecutable(filepath.Join(store.Root, b, "weft"))
	if err != nil {
		t.Fatal(err)
	}
	if old.Version != "agent-v1" || current.Version != "agent-v2" {
		t.Fatalf("rollback identities changed: old=%+v current=%+v", old, current)
	}
	for _, alias := range store.Aliases {
		identity, err := agentdeploy.PreparedIdentityForExecutable(alias)
		if err != nil || identity.Version != "agent-v2" {
			t.Fatalf("published alias lost the agent-only upgrade: %+v, %v", identity, err)
		}
	}
	if again := mustInstall(t, store, binary); again != b {
		t.Fatal("reinstallation created an extra version")
	}
	state, err = store.readState()
	if err != nil {
		t.Fatal(err)
	}
	if state.Rollback != a {
		t.Fatal("same-version install discarded its immediate predecessor")
	}
}
