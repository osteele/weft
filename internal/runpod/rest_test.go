package runpod

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
)

func TestFetchPodDetailRejectsHTTPError(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"invalid API key"}`))
	}))
	defer server.Close()

	oldEndpoint := v2EndpointURL
	t.Cleanup(func() { v2EndpointURL = oldEndpoint })
	v2EndpointURL = server.URL

	_, err := fetchPodDetail(context.Background(), "pod-123")
	if err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("fetchPodDetail error = %v, want HTTP 401", err)
	}
}

func TestFetchPodDetailRejectsNullResponse(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("null"))
	}))
	defer server.Close()

	oldEndpoint := v2EndpointURL
	t.Cleanup(func() { v2EndpointURL = oldEndpoint })
	v2EndpointURL = server.URL

	_, err := fetchPodDetail(context.Background(), "pod-123")
	if err == nil {
		t.Fatal("fetchPodDetail accepted null response")
	}
}

func TestFetchPodDetailRejectsMissingIdentity(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	for _, body := range []string{`{}`, `{"status":"RUNNING"}`} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(body))
		}))
		defer server.Close()

		oldEndpoint := v2EndpointURL
		t.Cleanup(func() { v2EndpointURL = oldEndpoint })
		v2EndpointURL = server.URL

		_, err := fetchPodDetail(context.Background(), "pod-123")
		if err == nil {
			t.Fatalf("fetchPodDetail accepted missing-identity response %q", body)
		}
	}
}

func TestFetchPodDetailReturnsValidPod(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"pod-123","name":"pytorch-training","status":"RUNNING","cost":0.44,"dataCenterId":"EU-SE-1","ssh":{"direct":{"host":"195.26.233.3","port":34446,"username":"root","command":"ssh root@195.26.233.3 -p 34446"},"proxy":null},"gpu":{"id":"NVIDIA GeForce RTX 4090","count":1}}`))
	}))
	defer server.Close()

	oldEndpoint := v2EndpointURL
	t.Cleanup(func() { v2EndpointURL = oldEndpoint })
	v2EndpointURL = server.URL

	pod, err := fetchPodDetail(context.Background(), "pod-123")
	if err != nil {
		t.Fatalf("fetchPodDetail: %v", err)
	}
	if pod.ID != "pod-123" {
		t.Fatalf("pod.ID = %q, want pod-123", pod.ID)
	}
	if pod.Status != "RUNNING" {
		t.Fatalf("pod.Status = %q, want RUNNING", pod.Status)
	}
	if pod.MachineID != "" || pod.DataCenter != "EU-SE-1" || pod.CostPerHour != 0.44 || pod.SSHHost != "195.26.233.3" || pod.SSHPort != 34446 {
		t.Fatalf("unexpected v2 pod metadata: %+v", pod)
	}
}

func TestFetchPodDetailRejectsLegacyPodWrapper(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"pod":{"id":"pod-456","desiredStatus":"RUNNING"}}`))
	}))
	defer server.Close()

	oldEndpoint := v2EndpointURL
	t.Cleanup(func() { v2EndpointURL = oldEndpoint })
	v2EndpointURL = server.URL

	if _, err := fetchPodDetail(context.Background(), "pod-456"); err == nil {
		t.Fatal("v2 pod endpoint must not accept a legacy pod wrapper")
	}
}

func TestFetchPodDetailNotFound(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"pod not found"}`))
	}))
	defer server.Close()

	oldEndpoint := v2EndpointURL
	t.Cleanup(func() { v2EndpointURL = oldEndpoint })
	v2EndpointURL = server.URL

	_, err := fetchPodDetail(context.Background(), "pod-missing")
	if !errors.Is(err, cloud.ErrInstanceNotFound) {
		t.Fatalf("fetchPodDetail error = %v, want ErrInstanceNotFound", err)
	}
}

func TestUnwrapPodObject(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	tests := []struct {
		name string
		in   map[string]any
		want string
	}{
		{"top-level", map[string]any{"id": "a"}, "a"},
		{"pod wrapper", map[string]any{"pod": map[string]any{"id": "b"}}, "b"},
		{"data wrapper", map[string]any{"data": map[string]any{"id": "c"}}, "c"},
		{"prefers pod over data", map[string]any{"pod": map[string]any{"id": "p"}, "data": map[string]any{"id": "d"}}, "p"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := unwrapPodObject(tc.in)
			if got["id"] != tc.want {
				t.Fatalf("unwrapPodObject id = %v, want %v", got["id"], tc.want)
			}
		})
	}
}

func TestFetchPodDetailRejectsMalformedJSON(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{invalid`))
	}))
	defer server.Close()

	oldEndpoint := v2EndpointURL
	t.Cleanup(func() { v2EndpointURL = oldEndpoint })
	v2EndpointURL = server.URL

	_, err := fetchPodDetail(context.Background(), "pod-123")
	if err == nil {
		t.Fatal("fetchPodDetail accepted malformed JSON")
	}
}

func TestFetchPodDetailIncludesInstanceIDInURL(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	var gotPath string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"pod-123"}`))
	}))
	defer server.Close()

	oldEndpoint := v2EndpointURL
	t.Cleanup(func() { v2EndpointURL = oldEndpoint })
	v2EndpointURL = server.URL

	_, err := fetchPodDetail(context.Background(), "pod-123")
	if err != nil {
		t.Fatalf("fetchPodDetail: %v", err)
	}
	if !strings.HasSuffix(gotPath, "/pods/pod-123") {
		t.Fatalf("URL path = %q, want /pods/pod-123 suffix", gotPath)
	}
}

// TestFetchPodDetailDoesNotLeakKey verifies that URL path/query and error text
// do not include the API key.
func TestFetchPodDetailDoesNotLeakKey(t *testing.T) {
	t.Setenv("RUNPOD_API_KEY", "test-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"bad request"}`))
	}))
	defer server.Close()

	oldEndpoint := v2EndpointURL
	t.Cleanup(func() { v2EndpointURL = oldEndpoint })
	v2EndpointURL = server.URL

	t.Setenv("RUNPOD_API_KEY", "super-secret-key")
	_, err := fetchPodDetail(context.Background(), "pod-123")
	if err == nil {
		t.Fatal("expected error")
	}
	if strings.Contains(err.Error(), "super-secret-key") {
		t.Fatalf("error leaks API key: %v", err)
	}
}
