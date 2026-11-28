package dataloc

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestProbeHFTokenAcceptsValidToken(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/whoami-v2" {
			t.Errorf("path = %q", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer good-token" {
			t.Errorf("auth header = %q", r.Header.Get("Authorization"))
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"name": "octocat"}`))
	}))
	defer server.Close()
	restore := OverrideHFURLsForTesting(server.URL, server.Client())
	defer restore()

	account, status, err := ProbeHFToken("good-token")
	if err != nil {
		t.Fatalf("ProbeHFToken: %v", err)
	}
	if status != http.StatusOK || account != "octocat" {
		t.Fatalf("account = %q, status = %d", account, status)
	}
}

func TestProbeHFTokenReportsAuthRejection(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer server.Close()
	restore := OverrideHFURLsForTesting(server.URL, server.Client())
	defer restore()

	_, status, err := ProbeHFToken("stale-token")
	if err == nil {
		t.Fatal("expected an error for a rejected token")
	}
	if status != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", status)
	}
	if strings.Contains(err.Error(), "stale-token") {
		t.Fatalf("error carries the token: %v", err)
	}
}

func TestProbeHFTokenTransportFailureIsNotAuthRejection(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}))
	url := server.URL
	server.Close() // closed port: a transport failure, never evidence about the token
	restore := OverrideHFURLsForTesting(url, &http.Client{})
	defer restore()

	_, status, err := ProbeHFToken("any-token")
	if err == nil {
		t.Fatal("expected a transport error")
	}
	if status != 0 {
		t.Fatalf("status = %d, want 0 so callers classify it as unknown", status)
	}
}
