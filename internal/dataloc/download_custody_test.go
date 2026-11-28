package dataloc

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/ssh"
)

func TestDetachedSpawnReplyLossKeepsOutcomeUnknown(t *testing.T) {
	original := hostCommandRunner
	t.Cleanup(func() { hostCommandRunner = original })
	hostCommandRunner = func(context.Context, string, string) (string, string, error) {
		return "", "", errors.New("connection lost after command submission")
	}
	_, _, err := runDetachedRemoteCommand(t.Context(), "host-alpha", "true", nil, "1794560000-0000000000000001")
	if !IsRemoteRunUnconfirmed(err) {
		t.Fatalf("lost acknowledgement became a confirmed failed download: %v", err)
	}
}

func TestDetachedClosedTransportIsConfirmedNotStarted(t *testing.T) {
	pool := ssh.NewSessionPool(1, 1)
	pool.Close()
	original := hostCommandRunner
	t.Cleanup(func() { hostCommandRunner = original })
	hostCommandRunner = func(_ context.Context, host, command string) (string, string, error) {
		return pool.Execute(host, command, 0)
	}
	_, _, err := runDetachedRemoteCommand(t.Context(), "host-alpha", "true", nil, "1794560000-0000000000000002")
	if !errors.Is(err, ssh.ErrCommandNotStarted) || IsRemoteRunUnconfirmed(err) {
		t.Fatalf("closed transport must prove that no detached run was submitted: %v", err)
	}
}

func TestDetachedPreparationFailureCannotStartDownload(t *testing.T) {
	home := t.TempDir()
	if err := os.WriteFile(filepath.Join(home, ".cache"), []byte("not a directory"), 0600); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(home, "download-started")
	original := hostCommandRunner
	t.Cleanup(func() { hostCommandRunner = original })
	hostCommandRunner = func(ctx context.Context, _, command string) (string, string, error) {
		process := exec.CommandContext(ctx, "sh", "-c", command)
		process.Env = append(os.Environ(), "HOME="+home)
		var stdout, stderr strings.Builder
		process.Stdout, process.Stderr = &stdout, &stderr
		err := process.Run()
		return stdout.String(), stderr.String(), err
	}
	command := "touch '" + strings.ReplaceAll(sentinel, "'", "'\"'\"'") + "'"
	_, stderr, err := runDetachedRemoteCommand(t.Context(), "host-alpha", command, nil, "1794560000-0000000000000003")
	if err == nil || IsRemoteRunUnconfirmed(err) {
		t.Fatalf("the spawn script positively failed before submitting the download: %v", err)
	}
	if _, err := os.Stat(sentinel); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("preparation failure allowed the download command to run: %v", err)
	}
	formatted := formatHFDownloadError("host-alpha", DataAsset{Kind: AssetHFModel, ID: "org/model"}, stderr, err)
	if stderr == "" || !strings.Contains(formatted.Error(), normalizeShellStderr(stderr)) {
		t.Fatalf("the user-visible error lost the remote preparation diagnostic: %v", formatted)
	}
}
