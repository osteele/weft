package cmd

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/secretmigrate"
	"github.com/osteele/weft/internal/secrets"
)

func writeMigrateFixtures(t *testing.T) (configPath, legacyPath, storePath string) {
	t.Helper()
	dir := t.TempDir()
	// The legacy config file resolves as $XDG_CONFIG_HOME/weft/config, so it
	// lives in the weft subdirectory of the fixture XDG root.
	configPath = filepath.Join(dir, "config.toml")
	legacyPath = filepath.Join(dir, "weft", "config")
	storePath = filepath.Join(dir, "secrets.json")
	if err := os.MkdirAll(filepath.Dir(legacyPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, []byte(`
[r2]
bucket = "weft"
access_key_id = "AKIALAUNCHER"
secret_access_key = "launcher-secret"
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(legacyPath, []byte("ANTHROPIC_API_KEY=anthropic-legacy\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return configPath, legacyPath, storePath
}

func TestSecretMigrateCommandDryRunByDefaultThenApply(t *testing.T) {
	useDoctorStore(t)
	configPath, legacyPath, _ := writeMigrateFixtures(t)
	restore := config.SetConfigPathsForTesting(configPath, "")
	defer restore()

	// XDG points at the fixture root so the legacy file is found.
	t.Setenv("XDG_CONFIG_HOME", filepath.Dir(filepath.Dir(legacyPath)))

	runMigrate := func(apply bool, conflict string) (string, error) {
		buf := &bytes.Buffer{}
		cmd := secretMigrateCmd
		cmd.SetOut(buf)
		cmd.SetErr(buf)
		origApply, origConflict := migrateApply, migrateConflict
		migrateApply, migrateConflict = apply, conflict
		defer func() { migrateApply, migrateConflict = origApply, origConflict }()
		err := cmd.RunE(cmd, nil)
		return buf.String(), err
	}

	out, err := runMigrate(false, "")
	if err != nil {
		t.Fatalf("dry run: %v", err)
	}
	if !strings.Contains(out, "Dry run") || !strings.Contains(out, "config.toml r2.access_key_id") {
		t.Fatalf("dry run output = %q", out)
	}
	if strings.Contains(out, "AKIALAUNCHER") {
		t.Fatal("dry run leaked a credential value")
	}
	if got := readFile(t, configPath); !strings.Contains(got, "AKIALAUNCHER") {
		t.Fatal("dry run rewrote config.toml")
	}

	if _, err := runMigrate(true, ""); err != nil {
		t.Fatalf("apply: %v", err)
	}
	if got := readFile(t, configPath); strings.Contains(got, "AKIALAUNCHER") {
		t.Fatalf("apply left plaintext in config.toml:\n%s", got)
	}
	value, err := secrets.Get("r2-access-key-id")
	if err != nil || value != "AKIALAUNCHER" {
		t.Fatalf("stored value = %q, %v", value, err)
	}
	value, err = secrets.Get("anthropic_api_key")
	if err != nil || value != "anthropic-legacy" {
		t.Fatalf("legacy value = %q, %v", value, err)
	}
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(data)
}

func TestSecretMigrateCommandRejectsUnknownConflictPolicy(t *testing.T) {
	useDoctorStore(t)
	configPath, _, _ := writeMigrateFixtures(t)
	restore := config.SetConfigPathsForTesting(configPath, "")
	defer restore()
	t.Setenv("XDG_CONFIG_HOME", filepath.Dir(filepath.Dir(configPath)))

	buf := &bytes.Buffer{}
	cmd := secretMigrateCmd
	cmd.SetOut(buf)
	cmd.SetErr(buf)
	origApply, origConflict := migrateApply, migrateConflict
	migrateApply, migrateConflict = true, "maybe"
	defer func() { migrateApply, migrateConflict = origApply, origConflict }()
	err := cmd.RunE(cmd, nil)
	if err == nil || !strings.Contains(err.Error(), "unknown --conflict") {
		t.Fatalf("err = %v, want an unknown --conflict error", err)
	}
}

func TestSecretMigrateCommandReportsConflictAndRequiresChoice(t *testing.T) {
	useDoctorStore(t)
	configPath, _, _ := writeMigrateFixtures(t)
	restore := config.SetConfigPathsForTesting(configPath, "")
	defer restore()
	t.Setenv("XDG_CONFIG_HOME", filepath.Dir(filepath.Dir(configPath)))
	if err := secrets.Set("r2-access-key-id", "a-different-existing-value"); err != nil {
		t.Fatalf("Set: %v", err)
	}

	buf := &bytes.Buffer{}
	cmd := secretMigrateCmd
	cmd.SetOut(buf)
	cmd.SetErr(buf)
	origApply, origConflict := migrateApply, migrateConflict
	migrateApply, migrateConflict = true, ""
	defer func() { migrateApply, migrateConflict = origApply, origConflict }()
	err := cmd.RunE(cmd, nil)
	var conflict *secretmigrate.ConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("err = %v, want ConflictError", err)
	}
	if got := readFile(t, configPath); !strings.Contains(got, "AKIALAUNCHER") {
		t.Fatalf("refused apply rewrote config.toml:\n%s", got)
	}
}
