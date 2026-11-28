package cmd

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/osteele/weft/internal/secretprobe"
	"github.com/osteele/weft/internal/secrets"
)

func useHFAccessStore(t *testing.T) {
	t.Helper()
	t.Setenv("WEFT_SECRET_BACKEND", "file")
	t.Setenv("WEFT_SECRET_STORE", filepath.Join(t.TempDir(), "secrets.json"))
}

// Route the real probe's HTTP requests to a local server; no application
// function or provider verdict is replaced.
type hfAccessTestTransport struct {
	origin *url.URL
	base   *http.Transport
}

func (transport hfAccessTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" || req.URL.Host != "huggingface.co" {
		return nil, fmt.Errorf("unexpected HF probe endpoint")
	}
	local := req.Clone(req.Context())
	local.URL.Scheme, local.URL.Host = transport.origin.Scheme, transport.origin.Host
	return transport.base.RoundTrip(local)
}

func serveHFAccessCLI(t *testing.T, handler http.HandlerFunc) {
	t.Helper()
	server := httptest.NewServer(handler)
	origin, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	previous := http.DefaultTransport
	transport := &http.Transport{}
	http.DefaultTransport = hfAccessTestTransport{origin: origin, base: transport}
	t.Cleanup(func() {
		http.DefaultTransport = previous
		transport.CloseIdleConnections()
		server.Close()
	})
}

func runSecretHFAccessCLI(t *testing.T, args ...string) (string, error) {
	t.Helper()
	previousArgs := rootCmd.Flags().Args()
	previousOut, previousErr := rootCmd.OutOrStdout(), rootCmd.ErrOrStderr()
	previousJSON := secretHFAccessJSON
	jsonFlag := secretHFAccessCmd.Flags().Lookup("json")
	previousChanged := jsonFlag.Changed
	t.Cleanup(func() {
		rootCmd.SetArgs(previousArgs)
		rootCmd.SetOut(previousOut)
		rootCmd.SetErr(previousErr)
		secretHFAccessJSON = previousJSON
		jsonFlag.Changed = previousChanged
	})
	var out bytes.Buffer
	rootCmd.SetOut(&out)
	rootCmd.SetErr(io.Discard)
	secretHFAccessJSON = false
	rootCmd.SetArgs(append([]string{"secret", "hf-access"}, args...))
	_, err := rootCmd.ExecuteC()
	return out.String(), err
}

func TestSecretHFAccessCLIUsesStoredCredentialAndIndependentHubAnswers(t *testing.T) {
	useHFAccessStore(t)
	const storedToken = "fake-stored-staging-credential"
	if err := secrets.Set("hf", storedToken); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HF_TOKEN", "fake-different-environment-credential")
	var mu sync.Mutex
	seen := make(map[string]string)
	serveHFAccessCLI(t, func(w http.ResponseWriter, req *http.Request) {
		mu.Lock()
		seen[req.URL.Path] = req.Header.Get("Authorization")
		mu.Unlock()
		if req.Method != http.MethodGet {
			t.Errorf("probe method = %q", req.Method)
		}
		switch req.URL.Path {
		case "/api/models/google/gemma-2b/auth-check":
			w.WriteHeader(http.StatusOK)
		case "/api/models/meta-llama/Llama-3-8B/auth-check":
			w.WriteHeader(http.StatusForbidden)
		case "/api/models/org/checkpoint-v1/auth-check":
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			t.Errorf("unexpected model endpoint %q", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
		_, _ = fmt.Fprint(w, storedToken)
	})
	models := []string{"google/gemma-2b", "meta-llama/Llama-3-8B", "org/checkpoint-v1"}
	out, err := runSecretHFAccessCLI(t, append(models, "--json")...)
	if err == nil {
		t.Fatal("mixed repository access must return nonzero")
	}
	var report secretHFAccessReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("invalid or repeated JSON report: %v", err)
	}
	if report.APIVersion != "weft.secret.hf-access.v1" || report.Credential != "secret:hf" {
		t.Fatalf("missing versioned credential provenance: %+v", report)
	}
	want := []string{secretprobe.HFAccessAllowed, secretprobe.HFAccessDenied, secretprobe.HFAccessUnknown}
	if len(report.Results) != len(models) {
		t.Fatalf("results = %+v", report.Results)
	}
	mu.Lock()
	defer mu.Unlock()
	for i, result := range report.Results {
		if result.Model != models[i] || result.Status != want[i] {
			t.Fatalf("model result = %+v, want %s/%s", result, models[i], want[i])
		}
		if seen["/api/models/"+models[i]+"/auth-check"] != "Bearer "+storedToken {
			t.Fatalf("model %s was not checked with the stored credential", models[i])
		}
	}
	if strings.Contains(out, storedToken) || strings.Contains(out, "fake-different-environment-credential") {
		t.Fatal("CLI report exposed a credential")
	}
}

func TestSecretHFAccessCLIAllAllowedExitsZero(t *testing.T) {
	useHFAccessStore(t)
	if err := secrets.Set("hf", "fake-stored-staging-credential"); err != nil {
		t.Fatal(err)
	}
	serveHFAccessCLI(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	out, err := runSecretHFAccessCLI(t, "google/gemma-2b", "meta-llama/Llama-3-8B", "--json")
	if err != nil {
		t.Fatalf("accessible repositories were refused: %v", err)
	}
	var report secretHFAccessReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if len(report.Results) != 2 || report.Results[0].Status != secretprobe.HFAccessAllowed || report.Results[1].Status != secretprobe.HFAccessAllowed {
		t.Fatalf("allowed repositories misclassified: %+v", report.Results)
	}
}

func TestSecretHFAccessCLIUnavailableCredentialIsUnknownWithoutRequests(t *testing.T) {
	for _, unreadable := range []bool{false, true} {
		t.Run(fmt.Sprintf("unreadable=%t", unreadable), func(t *testing.T) {
			useHFAccessStore(t)
			if unreadable {
				if err := os.WriteFile(os.Getenv("WEFT_SECRET_STORE"), []byte("not-json"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			var requests atomic.Int32
			serveHFAccessCLI(t, func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				w.WriteHeader(http.StatusOK)
			})
			out, err := runSecretHFAccessCLI(t, "google/gemma-2b", "--json")
			if err == nil {
				t.Fatal("unavailable stored credential must not report access")
			}
			var report secretHFAccessReport
			if err := json.Unmarshal([]byte(out), &report); err != nil {
				t.Fatal(err)
			}
			if len(report.Results) != 1 || report.Results[0].Status != secretprobe.HFAccessUnknown {
				t.Fatalf("local credential failure became a Hub verdict: %+v", report.Results)
			}
			if requests.Load() != 0 {
				t.Fatal("request sent without a readable staging credential")
			}
		})
	}
}
