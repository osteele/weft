package agentdeploy

import (
	"bytes"
	"context"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestBuildNativeSourceEmbedsCurrentSourceIdentity(t *testing.T) {
	if testing.Short() {
		t.Skip("compiles the native agent")
	}
	root, err := RepoRoot()
	if err != nil {
		t.Fatal(err)
	}
	originalRoot := buildRepoRootFunc
	buildRepoRootFunc = func() (string, error) { return root, nil }
	t.Cleanup(func() { buildRepoRootFunc = originalRoot })
	version, err := LocalAgentSourceVersion()
	if err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(t.TempDir(), "weft-agent")
	var log bytes.Buffer
	if err := buildOnDemand(context.Background(), version, runtime.GOOS, runtime.GOARCH, output, &log, func(string) {}); err != nil {
		t.Fatalf("native source preparation failed: %v\n%s", err, log.String())
	}
	cmd := exec.Command(output, "--version")
	got, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("run prepared agent: %v\n%s", err, got)
	}
	if !strings.Contains(string(got), version) {
		t.Fatalf("prepared agent version output %q does not contain source hash %q", got, version)
	}
}

func TestBuildNativeSourceRejectsNonHostTarget(t *testing.T) {
	arch := "arm64"
	if runtime.GOARCH == arch {
		arch = "amd64"
	}
	if err := buildNativeSource(context.Background(), "abc123", runtime.GOOS, arch, filepath.Join(t.TempDir(), "agent"), &bytes.Buffer{}, func(string) {}); err == nil {
		t.Fatal("native source builder accepted a non-host target")
	}
}
