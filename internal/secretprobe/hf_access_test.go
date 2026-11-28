package secretprobe

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// pinHFAccessServer points the auth-check probe at a test server while
// keeping the production redirect policy (redirects are never followed).
// It returns the client so a test can tighten, e.g., the timeout.
func pinHFAccessServer(t *testing.T, server *httptest.Server) *http.Client {
	t.Helper()
	previousBase, previousClient := hfAccessBaseURL, hfAccessClient
	t.Cleanup(func() { hfAccessBaseURL, hfAccessClient = previousBase, previousClient })
	hfAccessBaseURL = server.URL
	client := server.Client()
	client.Timeout = hfAccessProbeTimeout
	client.CheckRedirect = hfAccessNoRedirect
	hfAccessClient = client
	return client
}

func TestHFAccessChecksAuthCheckEndpointOnce(t *testing.T) {
	var requests int32
	var sawMethod, sawPath, sawAuth string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&requests, 1)
		sawMethod, sawPath, sawAuth = r.Method, r.URL.Path, r.Header.Get("Authorization")
		_, _ = w.Write([]byte(`{"access":true}`))
	}))
	defer server.Close()
	pinHFAccessServer(t, server)

	outcome := HFAccess(context.Background(), "google/gemma-2b", "stored-staging-token")

	if outcome.Status != HFAccessAllowed {
		t.Fatalf("HFAccess = %+v, want allowed", outcome)
	}
	if sawMethod != http.MethodGet {
		t.Fatalf("request method = %q, want GET", sawMethod)
	}
	if sawPath != "/api/models/google/gemma-2b/auth-check" {
		t.Fatalf("request path = %q, want the per-model auth-check endpoint", sawPath)
	}
	if sawAuth != "Bearer stored-staging-token" {
		t.Fatalf("request authorization = %q, want the bearer credential", sawAuth)
	}
	// One bounded request per model, no retries.
	if atomic.LoadInt32(&requests) != 1 {
		t.Fatalf("made %d requests, want exactly one", requests)
	}
	// A success body must never leak into the detail.
	if strings.Contains(outcome.Detail, "access") && strings.Contains(outcome.Detail, "true") {
		t.Fatalf("detail echoes the response body: %+v", outcome)
	}
}

func TestHFAccessPreservesNormalHFIDSemantics(t *testing.T) {
	var sawPath string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawPath = r.URL.Path
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	pinHFAccessServer(t, server)

	for _, modelID := range []string{
		"gpt2",
		"meta-llama/Llama-3-8B",
		"google/gemma-2b",
		"org.name/repo_name-1.0",
		"org/checkpoint-v1",
	} {
		if got := HFAccess(context.Background(), modelID, "tok"); got.Status != HFAccessAllowed {
			t.Fatalf("HFAccess(%q) = %+v, want allowed (normal HF IDs must stay supported)", modelID, got)
		}
		if sawPath != "/api/models/"+modelID+"/auth-check" {
			t.Fatalf("request path = %q, want the unescaped repo id in the path", sawPath)
		}
	}
}

func TestHFAccessClassifiesHubAnswers(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		body       string
		wantStatus string
	}{
		{"granted", http.StatusOK, `{"access":true}`, HFAccessAllowed},
		{"credential rejected", http.StatusUnauthorized, `{"error":"invalid credentials"}`, HFAccessDenied},
		{"gated no access", http.StatusForbidden, `{"error":"access denied"}`, HFAccessDenied},
		{"missing or invisible repo", http.StatusNotFound, `{"error":"repo not found"}`, HFAccessUnknown},
		{"rate limited", http.StatusTooManyRequests, "", HFAccessUnknown},
		{"server error", http.StatusServiceUnavailable, "", HFAccessUnknown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			pinHFAccessServer(t, server)

			got := HFAccess(context.Background(), "meta-llama/Llama-3-8B", "stored-staging-token")
			if got.Status != tc.wantStatus {
				t.Fatalf("HTTP %d = %+v, want %q", tc.status, got, tc.wantStatus)
			}
			if got.Detail == "" {
				t.Fatalf("HTTP %d produced no detail", tc.status)
			}
			// Response bodies, even the Hub's own error text, never reach output.
			if tc.body != "" && strings.Contains(got.Detail, `"error"`) {
				t.Fatalf("detail echoes the response body: %+v", got)
			}
		})
	}

	// A 404 must describe the ambiguity, not declare the repository absent.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	pinHFAccessServer(t, server)
	notFound := HFAccess(context.Background(), "meta-llama/Llama-3-8B", "tok")
	if notFound.Status != HFAccessUnknown || !strings.Contains(notFound.Detail, "not proof") {
		t.Fatalf("404 = %+v, want unknown with the inaccessible-or-absent ambiguity described", notFound)
	}
}

func TestHFAccessDoesNotFollowRedirects(t *testing.T) {
	var logins int32
	mux := http.NewServeMux()
	mux.HandleFunc("/api/models/google/gemma-2b/auth-check", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/login?next=hf_leakvalue1234567890", http.StatusFound)
	})
	mux.HandleFunc("/login", func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&logins, 1)
		w.WriteHeader(http.StatusOK)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	pinHFAccessServer(t, server)

	got := HFAccess(context.Background(), "google/gemma-2b", "stored-staging-token")

	// The login page's HTTP 200 must never read as access granted.
	if got.Status != HFAccessUnknown {
		t.Fatalf("redirect = %+v, want unknown", got)
	}
	if atomic.LoadInt32(&logins) != 0 {
		t.Fatalf("followed the redirect into the login page %d time(s)", logins)
	}
	if strings.Contains(got.Detail, "hf_leakvalue1234567890") {
		t.Fatalf("detail echoes the token-bearing redirect target: %+v", got)
	}
}

func TestHFAccessTimeoutIsUnknown(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(200 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	client := pinHFAccessServer(t, server)
	client.Timeout = 30 * time.Millisecond

	got := HFAccess(context.Background(), "google/gemma-2b", "stored-staging-token")

	// A timeout never reads as denied or as a broken token.
	if got.Status != HFAccessUnknown {
		t.Fatalf("timeout = %+v, want unknown", got)
	}
	if strings.Contains(got.Detail, "stored-staging-token") {
		t.Fatalf("timeout detail echoes the token: %+v", got)
	}
}

func TestHFAccessNeverEchoesCredentialOrBody(t *testing.T) {
	const token = "staging credential value 9876"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(fmt.Sprintf(`{"error":"your token %s is bad","Authorization":"Bearer %s"}`, token, token)))
	}))
	defer server.Close()
	pinHFAccessServer(t, server)

	got := HFAccess(context.Background(), "google/gemma-2b", token)

	if got.Status != HFAccessUnknown {
		t.Fatalf("server error = %+v, want unknown", got)
	}
	if strings.Contains(got.Detail, token) {
		t.Fatalf("detail echoes the credential: %+v", got)
	}

	// An unreachable endpoint is likewise unknown, never a verdict.
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closed.Close()
	pinHFAccessServer(t, closed)
	unreachable := HFAccess(context.Background(), "google/gemma-2b", token)
	if unreachable.Status != HFAccessUnknown {
		t.Fatalf("unreachable endpoint = %+v, want unknown", unreachable)
	}
	if strings.Contains(unreachable.Detail, token) {
		t.Fatalf("transport detail echoes the credential: %+v", unreachable)
	}
}

func TestHFAccessValidatesRepoIDsBeforeRequest(t *testing.T) {
	var requests int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&requests, 1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	pinHFAccessServer(t, server)

	for _, modelID := range []string{
		"",
		"   ",
		"hf:gpt2",
		"a/b/c",
		"org/..",
		"org/",
		"/repo",
		"meta-llama/Llama-3-8B extra",
	} {
		got := HFAccess(context.Background(), modelID, "stored-staging-token")
		if got.Status != HFAccessUnknown {
			t.Fatalf("HFAccess(%q) = %+v, want unknown without probing", modelID, got)
		}
		if got.Detail == "" {
			t.Fatalf("HFAccess(%q) produced no detail", modelID)
		}
	}
	if atomic.LoadInt32(&requests) != 0 {
		t.Fatalf("made %d requests for invalid repo ids, want none", requests)
	}
}
