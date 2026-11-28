package vastai

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/secrets"
)

func useFileSecretStore(t *testing.T) {
	t.Helper()
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "secrets.json"))
}

func TestReadAPIKeyPrefersStoredSecret(t *testing.T) {
	useFileSecretStore(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	// A plaintext CLI file also exists; the stored secret must win.
	if err := os.MkdirAll(filepath.Join(home, ".config", "vastai"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, ".config", "vastai", "vast_api_key"), []byte("file-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := secrets.Set(VastLauncherKeySecret, "stored-key"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	got, err := ReadAPIKey()
	if err != nil {
		t.Fatalf("ReadAPIKey: %v", err)
	}
	if got != "stored-key" {
		t.Fatalf("ReadAPIKey = %q, want the stored secret", got)
	}
}

func TestReadAPIKeyFallsBackToCLIFile(t *testing.T) {
	useFileSecretStore(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	if err := os.MkdirAll(filepath.Join(home, ".config", "vastai"), 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(home, ".config", "vastai", "vast_api_key")
	if err := os.WriteFile(path, []byte("  file-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := ReadAPIKey()
	if err != nil {
		t.Fatalf("ReadAPIKey: %v", err)
	}
	if got != "file-key" {
		t.Fatalf("ReadAPIKey = %q, want the trimmed file value", got)
	}
}

func TestReadAPIKeyUnreadableStoreIsAnErrorNotAFallback(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	if err := os.MkdirAll(filepath.Join(home, ".config", "vastai"), 0o700); err != nil {
		t.Fatal(err)
	}
	// A CLI file exists; an unreadable store must not silently act as that
	// (possibly different) key.
	if err := os.WriteFile(filepath.Join(home, ".config", "vastai", "vast_api_key"), []byte("file-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// A directory where the store file belongs cannot be read as a file.
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	storePath := filepath.Join(t.TempDir(), "store-dir")
	t.Setenv("WEFT_SECRET_STORE", storePath)
	if err := os.Mkdir(storePath, 0o700); err != nil {
		t.Fatal(err)
	}
	got, err := ReadAPIKey()
	if err == nil {
		t.Fatalf("ReadAPIKey = %q, want an error for the unreadable store", got)
	}
	if got != "" {
		t.Fatalf("ReadAPIKey = %q alongside the error, want empty", got)
	}
}

func TestProbeUserEndpointClassifiesResponses(t *testing.T) {
	t.Run("accepted", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer good-key" {
				t.Errorf("probe sent wrong auth header %q", r.Header.Get("Authorization"))
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"user": {"id": 7}}`))
		}))
		defer server.Close()
		status, err := probeUserEndpoint(server.URL, "good-key")
		if err != nil {
			t.Fatalf("probe: %v", err)
		}
		if status != http.StatusOK {
			t.Fatalf("status = %d", status)
		}
	})
	t.Run("rejected", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error": "bad key"}`))
		}))
		defer server.Close()
		status, err := probeUserEndpoint(server.URL, "bad-key")
		if err == nil {
			t.Fatal("expected an error for a rejected key")
		}
		if status != http.StatusUnauthorized {
			t.Fatalf("status = %d", status)
		}
		if strings.Contains(err.Error(), "bad-key") {
			t.Fatalf("error carries the key: %v", err)
		}
	})
	t.Run("unreachable", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
		server.Close() // a closed port: connection refused, not auth
		status, err := probeUserEndpoint(server.URL, "any-key")
		if err == nil {
			t.Fatal("expected a transport error")
		}
		if status != 0 {
			t.Fatalf("status = %d, want 0 for a transport failure", status)
		}
	})
}

func TestReadAPIKeyDoesNotSkipUnreadableEarlierCLIFile(t *testing.T) {
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "store.json"))
	home := t.TempDir()
	t.Setenv("HOME", home)
	first := filepath.Join(home, ".config", "vastai", "vast_api_key")
	if err := os.MkdirAll(first, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, ".vast_api_key"), []byte("other-account"), 0o600); err != nil {
		t.Fatal(err)
	}
	key, err := ReadAPIKey()
	if err == nil || key != "" {
		t.Fatalf("unreadable earlier source selected fallback account: %q, %v", key, err)
	}
}
