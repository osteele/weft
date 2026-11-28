package cmd

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/agentdeploy"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/r2"
	"github.com/spf13/cobra"
)

func TestEmptyAgentBundlePathsNeverResolveSource(t *testing.T) {
	if name := os.Getenv("WEFT_TEST_EMPTY_BUNDLE_PATH"); name != "" {
		os.Args = []string{os.Args[0], "build-agents", "--from-source", "--targets", runtime.GOOS + "-" + runtime.GOARCH, "--" + name, ""}
		if name == "bundle-cli" {
			os.Args = append(os.Args, "--export-bundle", filepath.Join(os.Getenv("HOME"), "bundle"))
		}
		if err := Execute(); err == nil {
			t.Fatal("empty bundle path was accepted")
		}
		return
	}
	dir := t.TempDir()
	marker := filepath.Join(dir, "go-invoked")
	spy := filepath.Join(dir, "go")
	if err := os.WriteFile(spy, []byte("#!/bin/sh\nprintf attempted > \"$WEFT_TEST_GO_MARKER\"\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	positive := exec.Command(spy)
	positive.Env = append(os.Environ(), "WEFT_TEST_GO_MARKER="+marker)
	if err := positive.Run(); err == nil {
		t.Fatal("compiler observer did not return its deliberate failure")
	}
	if data, err := os.ReadFile(marker); err != nil || string(data) != "attempted" {
		t.Fatalf("compiler observer positive control failed: data=%q error=%v", data, err)
	}
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"import-bundle", "export-bundle", "bundle-cli"} {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestEmptyAgentBundlePathsNeverResolveSource$")
			command.Dir = home
			command.Env = append(os.Environ(),
				"WEFT_TEST_EMPTY_BUNDLE_PATH="+name,
				"WEFT_TEST_GO_MARKER="+marker,
				"HOME="+home,
				"XDG_CONFIG_HOME="+filepath.Join(home, "config"),
				"XDG_STATE_HOME="+filepath.Join(home, "state"),
				"XDG_CACHE_HOME="+filepath.Join(home, "cache"),
				"PATH="+dir,
				"WEFT_PPROF=0",
				"WEFT_EVENT_ID=",
			)
			if output, err := command.CombinedOutput(); err != nil {
				t.Fatalf("empty-path command helper failed: %v\n%s", err, output)
			}
			if data, err := os.ReadFile(marker); !os.IsNotExist(err) {
				_ = os.Remove(marker)
				t.Fatalf("empty --%s invoked source tooling: data=%q error=%v", name, data, err)
			}
		})
	}
}

func TestRunAgentUploadFailureWarnsAndReturnsError(t *testing.T) {
	oldClient, oldEnsure := agentUploadClient, ensureAgentInR2
	t.Cleanup(func() { agentUploadClient, ensureAgentInR2 = oldClient, oldEnsure })
	agentUploadClient = func() (*r2.Client, bool, error) { return nil, true, nil }
	ensureAgentInR2 = func(context.Context, *r2.Client, string, string, string, io.Writer, agentdeploy.EnsureAgentProgressFunc) (string, error) {
		return "", errors.New("upload unavailable")
	}
	var stderr bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetErr(&stderr)
	err := runAgentUpload(cmd, "version-1")
	if err == nil {
		t.Fatal("runAgentUpload succeeded, want failure")
	}
	if !strings.Contains(stderr.String(), "warning: agent upload failed; rentals will upload lazily") {
		t.Fatalf("stderr = %q, want lazy-upload warning", stderr.String())
	}
}

func TestRunAgentUploadSkipsWithoutR2Configuration(t *testing.T) {
	oldClient, oldEnsure := agentUploadClient, ensureAgentInR2
	t.Cleanup(func() { agentUploadClient, ensureAgentInR2 = oldClient, oldEnsure })
	agentUploadClient = func() (*r2.Client, bool, error) { return nil, false, nil }
	ensureAgentInR2 = func(context.Context, *r2.Client, string, string, string, io.Writer, agentdeploy.EnsureAgentProgressFunc) (string, error) {
		t.Fatal("upload called without R2 configuration")
		return "", nil
	}
	var stdout bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&stdout)
	if err := runAgentUpload(cmd, "version-1"); err != nil {
		t.Fatalf("runAgentUpload: %v", err)
	}
	if !strings.Contains(stdout.String(), "R2 is not configured; skipping agent upload") {
		t.Fatalf("stdout = %q, want unconfigured message", stdout.String())
	}
}

func TestAgentUploadR2ConfigMatchesRentalSettings(t *testing.T) {
	t.Setenv("WEFT_R2_ACCOUNT_ID", "environment-account")
	t.Setenv("WEFT_R2_ACCESS_KEY_ID", "environment-access")
	t.Setenv("WEFT_R2_SECRET_ACCESS_KEY", "environment-secret")
	t.Setenv("WEFT_R2_BUCKET", "environment-bucket")
	cfg := &config.Config{R2: config.R2Config{
		AccountID: "rental-account", AccessKeyID: "rental-access",
		SecretAccessKey: "rental-secret", Bucket: "rental-bucket",
	}}
	oldLoad, oldNew := loadAgentUploadConfig, newAgentUploadR2Client
	t.Cleanup(func() { loadAgentUploadConfig, newAgentUploadR2Client = oldLoad, oldNew })
	loadAgentUploadConfig = func() (*config.Config, error) { return cfg, nil }
	var captured r2.Config
	newAgentUploadR2Client = func(got r2.Config) (*r2.Client, error) {
		captured = got
		return nil, nil
	}
	client, configured, err := configuredAgentUploadClient()
	if err != nil {
		t.Fatalf("configuredAgentUploadClient: %v", err)
	}
	if client != nil || !configured || captured.AccountID != "rental-account" || captured.AccessKeyID != "rental-access" ||
		captured.SecretAccessKey != "rental-secret" || captured.Bucket != "rental-bucket" {
		t.Fatalf("config=%+v configured=%v; want the rental launcher settings", captured, configured)
	}
}
