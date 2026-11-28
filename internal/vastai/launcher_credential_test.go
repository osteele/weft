package vastai

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/secrets"
)

// The launcher credential tests exercise the default CLIPath ("vastai")
// resolution path, so the store, HOME, and XDG config must all point at
// fixtures: without this, a failure would fall through to the real Keychain or
// the developer's own CLI key file instead of failing the test. The inherited
// VAST_API_KEY is removed for the same reason; tests that need one set it
// explicitly. These tests are sequential (no t.Parallel), so the direct
// environ manipulation is serialized by the test runner.
func isolateLauncherCredentialFixtures(t *testing.T) {
	t.Helper()
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "secrets.json"))
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(t.TempDir(), "xdg"))
	prev, had := os.LookupEnv("VAST_API_KEY")
	_ = os.Unsetenv("VAST_API_KEY")
	t.Cleanup(func() {
		if had {
			_ = os.Setenv("VAST_API_KEY", prev)
		}
	})
}

func writeCLIToolKeyFile(t *testing.T, home, key string) {
	t.Helper()
	dir := filepath.Join(home, ".config", "vastai")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "vast_api_key"), []byte(key+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// vastaiPathStub models CLI credential precedence and account-owned contracts.
func vastaiPathStub(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	argvFile := filepath.Join(dir, "argv.txt")
	script := `#!/bin/sh
if [ "${VAST_API_KEY+x}" = x ]; then
  key=$VAST_API_KEY
elif [ -f "$HOME/.config/vastai/vast_api_key" ]; then
  IFS= read -r key < "$HOME/.config/vastai/vast_api_key"
else
  key=""
fi
case "$key" in
  "$VAST_FIXTURE_STORED") contract=424242; email=acct-a@example.com;;
  "$VAST_FIXTURE_FILE") contract=434343; email=acct-b@example.com;;
  *) printf 'authentication required\n' >&2; exit 4;;
esac
printf '%s\n' "$@" >> "$VAST_ARGV_FILE"
for arg in "$@"; do
  case "$arg" in
    create) printf '{"new_contract": %s, "success": true}\n' "$contract"; exit 0;;
    search) printf '[{"id": 1, "gpu_name": "RTX 4090", "num_gpus": 1, "gpu_ram": 24564, "dph_total": 0.4, "reliability2": 0.99, "disk_space": 100.0, "cpu_cores_effective": 24.0, "cpu_ram": 131072.0, "verified": true}]\n'; exit 0;;
  esac
done
printf '{"credit": 12.5, "email": "%s", "can_pay": true}\n' "$email"
`
	writeExecutableStub(t, filepath.Join(dir, "vastai"), script)
	t.Setenv("VAST_FIXTURE_STORED", fixtureLauncherKey)
	t.Setenv("VAST_FIXTURE_FILE", fixtureCLIFileKey)
	t.Setenv("VAST_ARGV_FILE", argvFile)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return filepath.Join(dir, "vastai")
}

func recordedStubArgv(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(os.Getenv("VAST_ARGV_FILE"))
	if err != nil {
		t.Fatalf("stub recorded no argv: %v", err)
	}
	return string(data)
}

// The fixture key's format is deliberately arbitrary (punctuation, separators,
// spaces): no redaction helper recognizes it, so any diagnostic that carried
// it would fail these assertions.
const fixtureLauncherKey = `v0.lt-9f3c#Rotation+AB42==/acct-A stored`
const fixtureCLIFileKey = "cli-file-account-key"

// Balance and instance creation must act as the same stored account even when
// the CLI file and inherited environment identify different accounts.
func TestBalanceAndCLIOperationsActAsTheSameLauncherAccount(t *testing.T) {
	isolateLauncherCredentialFixtures(t)
	writeCLIToolKeyFile(t, os.Getenv("HOME"), fixtureCLIFileKey)
	if err := secrets.Set(VastLauncherKeySecret, fixtureLauncherKey); err != nil {
		t.Fatalf("store vast secret: %v", err)
	}
	cliPath := vastaiPathStub(t)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+fixtureLauncherKey {
			http.Error(w, "wrong account", http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"credit": 12.5, "email": "acct-a@example.com", "can_pay": true}`))
	}))
	defer server.Close()
	prevEndpoint := vastaiUserEndpoint
	vastaiUserEndpoint = server.URL
	t.Cleanup(func() { vastaiUserEndpoint = prevEndpoint })

	for _, client := range []*Client{NewClient(), {CLIPath: cliPath}} {
		user, err := client.ShowUser()
		if err != nil || user.Email != "acct-a@example.com" {
			t.Fatalf("balance account with CLI path %q: user=%+v err=%v", client.CLIPath, user, err)
		}
		instance, err := client.CreateInstance(1, CreateOpts{Image: "weft-test-image"})
		if err != nil || instance.ID != 424242 {
			t.Fatalf("created instance belongs to the wrong account with CLI path %q: instance=%+v err=%v", client.CLIPath, instance, err)
		}
	}
	if strings.Contains(recordedStubArgv(t), fixtureLauncherKey) {
		t.Fatal("the launcher key leaked into the CLI's argv")
	}
}

// A failing CLI operation's diagnostics must not carry the key either: the
// operation prefix and the stderr detail are built from argv and CLI output,
// and the key never enters either.
func TestCLIFailureDiagnosticsDoNotCarryTheLauncherKey(t *testing.T) {
	isolateLauncherCredentialFixtures(t)
	if err := secrets.Set(VastLauncherKeySecret, fixtureLauncherKey); err != nil {
		t.Fatalf("store vast secret: %v", err)
	}
	dir := t.TempDir()
	t.Setenv("VAST_ARGV_FILE", filepath.Join(dir, "argv.txt"))
	script := `#!/bin/sh
printf '%s\n' "$@" >> "$VAST_ARGV_FILE"
printf 'provider rejected %s\n' "$VAST_API_KEY" >&2
exit 3
`
	writeExecutableStub(t, filepath.Join(dir, "vastai"), script)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	_, err := NewClient().SearchOffers(OfferConstraints{})
	if err == nil {
		t.Fatal("SearchOffers should have failed against the failing stub")
	}
	if strings.Contains(err.Error(), fixtureLauncherKey) {
		t.Fatalf("failure diagnostics carry the launcher key: %v", err)
	}
	if strings.Contains(recordedStubArgv(t), fixtureLauncherKey) {
		t.Fatal("the launcher key leaked into the CLI's argv")
	}
}

// An inherited VAST_API_KEY in weft's own environment must not win over the
// stored launcher secret: the stored key is authoritative.
func TestStoredLauncherKeyOverridesInheritedCLIEnvCredential(t *testing.T) {
	isolateLauncherCredentialFixtures(t)
	t.Setenv("VAST_API_KEY", "inherited-env-account-key")
	if err := secrets.Set(VastLauncherKeySecret, fixtureLauncherKey); err != nil {
		t.Fatalf("store vast secret: %v", err)
	}
	vastaiPathStub(t)

	instance, err := NewClient().CreateInstance(1, CreateOpts{Image: "weft-test-image"})
	if err != nil || instance.ID != 424242 {
		t.Fatalf("inherited environment changed the launch account: instance=%+v err=%v", instance, err)
	}
}

// Missing credentials must leave the external CLI unauthenticated.
func TestNoLauncherCredentialLeavesCLIUnauthenticated(t *testing.T) {
	isolateLauncherCredentialFixtures(t)
	vastaiPathStub(t)

	instance, err := NewClient().CreateInstance(1, CreateOpts{Image: "weft-test-image"})
	if err == nil || instance != nil || !strings.Contains(err.Error(), "authentication required") {
		t.Fatalf("unauthenticated launch: instance=%+v err=%v", instance, err)
	}
}

// A confirmed-absent stored key permits the CLI-file account to launch.
func TestCLIFileFallbackLaunchesInTheFallbackAccount(t *testing.T) {
	isolateLauncherCredentialFixtures(t)
	writeCLIToolKeyFile(t, os.Getenv("HOME"), fixtureCLIFileKey)
	vastaiPathStub(t)

	instance, err := NewClient().CreateInstance(1, CreateOpts{Image: "weft-test-image"})
	if err != nil || instance.ID != 434343 {
		t.Fatalf("CLI-file fallback selected the wrong launch account: instance=%+v err=%v", instance, err)
	}
}

// An unreadable credential store must fail the CLI operation instead of
// silently acting as the CLI tool's own (possibly different) key.
func TestUnreadableStoreFailsCLIOperationsClosed(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(t.TempDir(), "xdg"))
	writeCLIToolKeyFile(t, home, fixtureCLIFileKey)
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	storePath := filepath.Join(t.TempDir(), "store-dir")
	if err := os.Mkdir(storePath, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WEFT_SECRET_STORE", storePath)

	dir := t.TempDir()
	t.Setenv("VAST_ENV_FILE", filepath.Join(dir, "env.txt"))
	t.Setenv("VAST_ARGV_FILE", filepath.Join(dir, "argv.txt"))
	writeExecutableStub(t, filepath.Join(dir, "vastai"), "#!/bin/sh\nprintf '%s' \"${VAST_API_KEY-__UNSET__}\" >> \"$VAST_ENV_FILE\"; printf '\\n' >> \"$VAST_ENV_FILE\"; printf '%s\\n' \"$@\" >> \"$VAST_ARGV_FILE\"\nprintf '[]'\n")
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	_, err := NewClient().SearchOffers(OfferConstraints{})
	if err == nil {
		t.Fatal("SearchOffers should fail when the credential store is unreadable")
	}
	if strings.Contains(err.Error(), fixtureCLIFileKey) {
		t.Fatalf("the error must not act as the CLI-file key: %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "argv.txt")); statErr == nil {
		t.Fatal("the CLI was invoked despite the unreadable credential store")
	}
}

func TestAvailabilityUsesAuthenticatedLauncherAccount(t *testing.T) {
	for _, tc := range []struct {
		name          string
		apiStatus     int
		apiBody       string
		cliScript     string
		admitted      bool
		recentSuccess bool
	}{
		{
			name:      "authenticated API survives broken CLI account query",
			apiStatus: http.StatusOK,
			apiBody:   `{"email":"launcher@example.com","credit":12.5,"can_pay":true}`,
			cliScript: "#!/bin/sh\nprintf 'authentication failed in CLI account query\\n' >&2\nexit 1\n",
			admitted:  true,
		},
		{
			name:      "API authentication rejection defeats CLI success",
			apiStatus: http.StatusUnauthorized,
			apiBody:   `{"error":true,"msg":"authentication failed"}`,
			cliScript: "#!/bin/sh\nprintf '%s\\n' '{\"email\":\"other@example.com\",\"credit\":99}'\n",
			admitted:  false,
		},
		{
			name:          "HTTP unauthorized defeats transient wording and recent success",
			apiStatus:     http.StatusUnauthorized,
			apiBody:       `{"error":true,"msg":"temporary failure"}`,
			cliScript:     "#!/bin/sh\nexit 1\n",
			recentSuccess: true,
		},
		{
			name:          "HTTP forbidden defeats transient wording and recent success",
			apiStatus:     http.StatusForbidden,
			apiBody:       `{"error":true,"msg":"temporary failure"}`,
			cliScript:     "#!/bin/sh\nexit 1\n",
			recentSuccess: true,
		},
		{
			name:          "temporary server failure retains recent-success grace",
			apiStatus:     http.StatusServiceUnavailable,
			apiBody:       `{"error":true,"msg":"temporary failure"}`,
			cliScript:     "#!/bin/sh\nexit 1\n",
			admitted:      true,
			recentSuccess: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateLauncherCredentialFixtures(t)
			if err := secrets.Set(VastLauncherKeySecret, fixtureLauncherKey); err != nil {
				t.Fatal(err)
			}
			bin := t.TempDir()
			writeExecutableStub(t, filepath.Join(bin, "vastai"), tc.cliScript)
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer "+fixtureLauncherKey {
					http.Error(w, "authentication failed", http.StatusUnauthorized)
					return
				}
				w.WriteHeader(tc.apiStatus)
				_, _ = w.Write([]byte(tc.apiBody))
			}))
			defer server.Close()
			previousEndpoint := vastaiUserEndpoint
			vastaiUserEndpoint = server.URL
			t.Cleanup(func() { vastaiUserEndpoint = previousEndpoint })
			if tc.recentSuccess {
				markAvailabilitySuccess(time.Now())
			}

			err := NewClient().Available()
			if admitted := err == nil; admitted != tc.admitted {
				t.Fatalf("provider admitted=%v, want %v; account error=%v", admitted, tc.admitted, err)
			}
			if !tc.admitted && !isVastAuthError(err) {
				t.Fatalf("account rejection lost authentication classification: %v", err)
			}
		})
	}
}

func TestAuthenticationRejectionInvalidatesAvailabilityGrace(t *testing.T) {
	isolateLauncherCredentialFixtures(t)
	if err := secrets.Set(VastLauncherKeySecret, fixtureLauncherKey); err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	writeExecutableStub(t, filepath.Join(bin, "vastai"), "#!/bin/sh\nexit 1\n")
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	statuses := make(chan int, 4)
	for _, status := range []int{http.StatusUnauthorized, http.StatusServiceUnavailable, http.StatusOK, http.StatusServiceUnavailable} {
		statuses <- status
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+fixtureLauncherKey {
			http.Error(w, "authentication failed", http.StatusUnauthorized)
			return
		}
		status := <-statuses
		w.WriteHeader(status)
		if status == http.StatusOK {
			_, _ = w.Write([]byte(`{"email":"launcher@example.com","credit":12.5}`))
		} else {
			_, _ = w.Write([]byte(`{"error":true,"msg":"temporary failure"}`))
		}
	}))
	defer server.Close()
	previousEndpoint := vastaiUserEndpoint
	vastaiUserEndpoint = server.URL
	t.Cleanup(func() { vastaiUserEndpoint = previousEndpoint })
	markAvailabilitySuccess(time.Now())
	client := NewClient()
	for step, wantAdmitted := range []bool{false, false, true, true} {
		err := client.Available()
		if admitted := err == nil; admitted != wantAdmitted {
			t.Fatalf("account transition %d admitted=%v, want %v; error=%v", step, admitted, wantAdmitted, err)
		}
		if step == 0 && !isVastAuthError(err) {
			t.Fatalf("HTTP authentication rejection lost its classification: %v", err)
		}
	}
}

func TestAvailabilityPreservesGraceForDNSFailure(t *testing.T) {
	isolateLauncherCredentialFixtures(t)
	if err := secrets.Set(VastLauncherKeySecret, fixtureLauncherKey); err != nil {
		t.Fatal(err)
	}
	vastaiPathStub(t)
	previousHTTPClient := http.DefaultClient
	http.DefaultClient = &http.Client{Transport: &http.Transport{
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			return nil, &net.DNSError{Err: "NXDOMAIN", Name: "console.vast.ai", IsNotFound: true}
		},
	}}
	t.Cleanup(func() {
		http.DefaultClient.CloseIdleConnections()
		http.DefaultClient = previousHTTPClient
		markAvailabilitySuccess(time.Time{})
	})
	for _, recentSuccess := range []bool{false, true} {
		markAvailabilitySuccess(time.Time{})
		if recentSuccess {
			markAvailabilitySuccess(time.Now())
		}
		err := NewClient().Available()
		if admitted := err == nil; admitted != recentSuccess {
			t.Fatalf("DNS failure admitted=%v with recent success=%v; error=%v", admitted, recentSuccess, err)
		}
	}
}
