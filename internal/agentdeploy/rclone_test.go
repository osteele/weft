package agentdeploy

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

// localStdinRunner exercises the convergence script for real under local bash,
// with HOME pointed at a temp tree and an explicit minimal environment so the
// ambient SSH_* variables never leak in.
func localStdinRunner(home string) func(host, command, stdin string) (string, string, error) {
	return func(_, command, stdin string) (string, string, error) {
		cmd := exec.Command("bash", "-c", command)
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home}
		cmd.Stdin = strings.NewReader(stdin)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		err := cmd.Run()
		return stdout.String(), stderr.String(), err
	}
}

func useLocalStdinRunner(t *testing.T, home string) {
	t.Helper()
	prev := stdinRunner
	stdinRunner = localStdinRunner(home)
	t.Cleanup(func() { stdinRunner = prev })
}

func inventoryR2Config() cloud.R2Config {
	return cloud.R2Config{
		AccountID:                "acct",
		AccessKeyID:              "launcher-key",
		SecretAccessKey:          "launcher-secret",
		Bucket:                   "weft",
		InventoryAccessKeyID:     "inventory-key",
		InventorySecretAccessKey: "inventory-secret",
	}
}

func rcloneConfPath(home string) string {
	return filepath.Join(home, ".config", "rclone", "rclone.conf")
}

func writeRcloneConf(t *testing.T, home, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(rcloneConfPath(home)), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(rcloneConfPath(home), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func readRcloneConf(t *testing.T, home string) string {
	t.Helper()
	data, err := os.ReadFile(rcloneConfPath(home))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestEnsureRcloneConfigCreatesFileWithInventoryKey(t *testing.T) {
	home := t.TempDir()
	useLocalStdinRunner(t, home)

	if err := EnsureRcloneConfig("host", inventoryR2Config()); err != nil {
		t.Fatal(err)
	}

	info, err := os.Stat(rcloneConfPath(home))
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("mode = %o, want 600", got)
	}
	content := readRcloneConf(t, home)
	want := cloud.GenerateRcloneConfig("acct", "inventory-key", "inventory-secret")
	if content != want {
		t.Fatalf("content =\n%s\nwant:\n%s", content, want)
	}
	if strings.Contains(content, "launcher-key") {
		t.Fatal("launcher key reached the inventory host")
	}
}

func TestEnsureRcloneConfigLauncherFallbackStillWorks(t *testing.T) {
	home := t.TempDir()
	useLocalStdinRunner(t, home)
	cfg := cloud.R2Config{AccountID: "acct", AccessKeyID: "launcher-key", SecretAccessKey: "launcher-secret"}

	if err := EnsureRcloneConfig("host", cfg); err != nil {
		t.Fatal(err)
	}

	content := readRcloneConf(t, home)
	want := cloud.GenerateRcloneConfig("acct", "launcher-key", "launcher-secret")
	if content != want {
		t.Fatalf("content =\n%s\nwant:\n%s", content, want)
	}
}

func TestEnsureRcloneConfigReplacesStaleSectionAndPreservesOtherRemotes(t *testing.T) {
	home := t.TempDir()
	useLocalStdinRunner(t, home)
	writeRcloneConf(t, home, `[other]
type = s3
provider = Other
access_key_id = keep-me
secret_access_key = keep-secret
endpoint = https://other.example

[r2]
type = s3
provider = Cloudflare
access_key_id = stale-key
secret_access_key = stale-secret
endpoint = https://acct.r2.cloudflarestorage.com
`)

	if err := EnsureRcloneConfig("host", inventoryR2Config()); err != nil {
		t.Fatal(err)
	}

	want := `[other]
type = s3
provider = Other
access_key_id = keep-me
secret_access_key = keep-secret
endpoint = https://other.example

` + cloud.GenerateRcloneConfig("acct", "inventory-key", "inventory-secret")
	if got := readRcloneConf(t, home); got != want {
		t.Fatalf("content =\n%s\nwant:\n%s", got, want)
	}
}

func TestEnsureRcloneConfigMatchingSectionLeavesFileUntouched(t *testing.T) {
	home := t.TempDir()
	useLocalStdinRunner(t, home)
	content := `[other]
type = s3
access_key_id = keep-me

` + cloud.GenerateRcloneConfig("acct", "inventory-key", "inventory-secret")
	writeRcloneConf(t, home, content)
	stale := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := os.Chtimes(rcloneConfPath(home), stale, stale); err != nil {
		t.Fatal(err)
	}

	if err := EnsureRcloneConfig("host", inventoryR2Config()); err != nil {
		t.Fatal(err)
	}

	if got := readRcloneConf(t, home); got != content {
		t.Fatalf("content changed:\n%s", got)
	}
	if info, err := os.Stat(rcloneConfPath(home)); err != nil {
		t.Fatal(err)
	} else if !info.ModTime().Equal(stale) {
		t.Fatalf("mtime = %v, want untouched %v", info.ModTime(), stale)
	}
}

func TestEnsureRcloneConfigHalfConfiguredInventoryErrors(t *testing.T) {
	home := t.TempDir()
	useLocalStdinRunner(t, home)
	content := "[other]\ntype = s3\naccess_key_id = keep-me\n"
	writeRcloneConf(t, home, content)
	cfg := inventoryR2Config()
	cfg.InventorySecretAccessKey = ""

	err := EnsureRcloneConfig("host", cfg)
	if err == nil {
		t.Fatal("half-configured inventory pair accepted")
	}
	if !strings.Contains(err.Error(), "[r2.inventory]") {
		t.Fatalf("error %q does not name [r2.inventory]", err)
	}
	if got := readRcloneConf(t, home); got != content {
		t.Fatalf("file changed on error:\n%s", got)
	}
}

// A pre-existing rclone.conf that already carries the right [r2] section
// is still tightened to 0600: it holds an R2 secret.
func TestEnsureRcloneConfigMatchingSectionTightensMode(t *testing.T) {
	home := t.TempDir()
	useLocalStdinRunner(t, home)
	content := cloud.GenerateRcloneConfig("acct", "inventory-key", "inventory-secret")
	writeRcloneConf(t, home, content)
	if err := os.Chmod(rcloneConfPath(home), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := EnsureRcloneConfig("host", inventoryR2Config()); err != nil {
		t.Fatal(err)
	}

	if got := readRcloneConf(t, home); got != content {
		t.Fatalf("content changed:\n%s", got)
	}
	if info, err := os.Stat(rcloneConfPath(home)); err != nil {
		t.Fatal(err)
	} else if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("mode = %o, want 600", got)
	}
}
