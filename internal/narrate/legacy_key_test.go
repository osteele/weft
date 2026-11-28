package narrate

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/secrets"
)

func TestLookupProviderAPIKeyResolvesLegacySecretReference(t *testing.T) {
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "secrets.json"))
	if err := secrets.Set("anthropic_api_key", "stored-anthropic-key"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	dir := filepath.Join(home, ".config", "weft")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	legacy := "ANTHROPIC_API_KEY=secret:anthropic_api_key\nOTHER=untouched\n"
	if err := os.WriteFile(filepath.Join(dir, "config"), []byte(legacy), 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := LookupProviderAPIKey(ProviderAnthropic, "")
	if err != nil {
		t.Fatalf("LookupProviderAPIKey: %v", err)
	}
	if got != "stored-anthropic-key" {
		t.Fatalf("LookupProviderAPIKey = %q, want the stored value", got)
	}
}

func TestLookupProviderAPIKeyMissingReferenceFailsClosed(t *testing.T) {
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "secrets.json"))
	home := t.TempDir()
	t.Setenv("HOME", home)
	dir := filepath.Join(home, ".config", "weft")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config"), []byte("ANTHROPIC_API_KEY=secret:absent\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// A configured reference the store cannot serve is an error naming the
	// key, never an empty key: an empty key would silently disable the
	// feature instead of reporting the broken reference.
	got, err := LookupProviderAPIKey(ProviderAnthropic, "")
	if got != "" {
		t.Fatalf("LookupProviderAPIKey = %q, want empty alongside the error", got)
	}
	if !errors.Is(err, secrets.ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
	if !strings.Contains(err.Error(), "ANTHROPIC_API_KEY") {
		t.Fatalf("error %q does not name the legacy config key", err)
	}
}

func TestLookupProviderAPIKeyUnreadableLegacyConfigIsAnError(t *testing.T) {
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "secrets.json"))
	home := t.TempDir()
	t.Setenv("HOME", home)
	dir := filepath.Join(home, ".config", "weft")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	// A directory where the config file belongs cannot be read as a file.
	if err := os.Mkdir(filepath.Join(dir, "config"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := LookupProviderAPIKey(ProviderAnthropic, ""); err == nil {
		t.Fatal("expected an error for an unreadable legacy config file")
	}
}

func TestLookupProviderAPIKeyNoConfigAnywhereReadsAsUnset(t *testing.T) {
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "secrets.json"))
	t.Setenv("HOME", t.TempDir())
	t.Setenv("ANTHROPIC_API_KEY", "")
	got, err := LookupProviderAPIKey(ProviderAnthropic, "")
	if err != nil {
		t.Fatalf("LookupProviderAPIKey: %v", err)
	}
	if got != "" {
		t.Fatalf("LookupProviderAPIKey = %q, want empty when nothing is configured", got)
	}
}
